//! Resolve individual Nix misses on ready members of the fixed builder pool.
mod broker;
mod executor;
mod hook;
mod placement;

use crate::{
    node::Node,
    online_rpc::{
        Config,
        wire::{
            build_pool_client::BuildPoolClient,
            build_pool_server::{BuildPool, BuildPoolServer},
            *,
        },
    },
};
use anyhow::{Context, Result, ensure};
use prost::Message;
use std::{
    io::{Read, Write},
    path::Path,
    sync::Arc,
    time::Duration,
};
use subtle::ConstantTimeEq;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{
    Request, Response, Status,
    transport::{Channel, Endpoint},
};

const FRAME: usize = 64 * 1024 * 1024;
const LOCAL: &str = "local?path-info-cache-size=0";
const SOCKET: &str = "/run/distributed-nix/dispatch.sock";
const SETUP: Duration = Duration::from_secs(2);
type Stream<T> = ReceiverStream<Result<T, Status>>;

fn unavailable(e: impl std::fmt::Display) -> Status {
    Status::unavailable(e.to_string().chars().take(512).collect::<String>())
}

async fn read_frame<T: Message + Default>(socket: &mut UnixStream) -> Result<T> {
    let n = socket.read_u32().await? as usize;
    ensure!(n <= FRAME, "oversized hook message");
    let mut bytes = vec![0; n];
    socket.read_exact(&mut bytes).await?;
    Ok(T::decode(&bytes[..])?)
}

async fn write_frame<T: Message>(socket: &mut UnixStream, message: &T) -> Result<()> {
    let len = message.encoded_len();
    ensure!(len <= FRAME, "oversized hook message");
    socket.write_u32(len as u32).await?;
    socket.write_all(&message.encode_to_vec()).await?;
    Ok(())
}

#[derive(Clone)]
pub(crate) struct Pool {
    node: Node,
    index: usize,
    peers: Arc<Vec<BuildPoolClient<Channel>>>,
    exports: Arc<Vec<crate::transport::Client>>,
    token: tonic::metadata::MetadataValue<tonic::metadata::Ascii>,
    routes: placement::Routes,
    jobs: executor::Jobs,
}

impl Pool {
    pub(crate) fn new(node: Node, config: Config) -> Result<Self> {
        let token = config.token()?;
        let exports = config
            .nodes
            .iter()
            .map(|address| crate::transport::Client::new(address, &token, false))
            .collect::<Result<Vec<_>>>()?;
        let peers = config
            .nodes
            .iter()
            .map(|address| -> Result<_> {
                let channel = Endpoint::from_shared(format!("http://{address}"))?
                    .connect_timeout(SETUP)
                    .http2_keep_alive_interval(Duration::from_secs(15))
                    .keep_alive_timeout(Duration::from_secs(10))
                    .keep_alive_while_idle(true)
                    .connect_lazy();
                Ok(BuildPoolClient::new(channel).max_encoding_message_size(FRAME))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            node,
            index: config.index,
            peers: Arc::new(peers),
            token: format!("Bearer {token}").parse()?,
            exports: Arc::new(exports),
            routes: Default::default(),
            jobs: Default::default(),
        })
    }

    pub(crate) fn server(self) -> BuildPoolServer<Self> {
        BuildPoolServer::new(self).max_decoding_message_size(FRAME)
    }

    fn authenticate<T>(&self, request: &Request<T>, coordinator: bool) -> Result<(), Status> {
        let auth = request
            .metadata()
            .get("authorization")
            .map(|v| v.as_bytes())
            .unwrap_or_default();
        if !bool::from(auth.ct_eq(self.token.as_bytes())) {
            return Err(Status::unauthenticated("invalid builder token"));
        }
        if coordinator != (self.index == 0)
            || self.peers.len() < 3
            || !Path::new(crate::pod::READY).exists()
        {
            return Err(Status::failed_precondition(
                "wrong role, draining or not ready",
            ));
        }
        Ok(())
    }

    fn validate(&self, job: &BuildRequest) -> Result<(), Status> {
        let origin = job.origin as usize;
        if origin == 0
            || origin >= self.peers.len()
            || !job.drv.ends_with(".drv")
            || !crate::manifest::valid_path(&job.drv)
            || job.outputs.is_empty()
            || !job
                .outputs
                .iter()
                .all(|p| crate::manifest::valid_path(p) && p != &job.drv)
            || !job.outputs.windows(2).all(|p| p[0] < p[1])
            || (job.willing && job.local_slots == 0)
            || job.failed_target as usize >= self.peers.len()
            || (job.failed_target != 0 && (job.local_slots != 0 || job.failed_target == job.origin))
        {
            return Err(Status::invalid_argument("invalid build request"));
        }
        Ok(())
    }

    fn request<T>(&self, v: T) -> Request<T> {
        let mut req = Request::new(v);
        req.metadata_mut()
            .insert("authorization", self.token.clone());
        req
    }

    fn export(&self, from: usize) -> Result<&crate::transport::Client> {
        ensure!(from != self.index && from > 0, "invalid source builder");
        self.exports.get(from).context("unknown source")
    }
}

#[tonic::async_trait]
impl BuildPool for Pool {
    async fn inspect(&self, r: Request<BuildRequest>) -> Result<Response<BuildOffer>, Status> {
        self.authenticate(&r, false)?;
        self.validate(r.get_ref())?;
        let offer = self
            .inspect_local(r.into_inner())
            .await
            .map_err(unavailable)?;
        Ok(Response::new(offer))
    }

    type PlaceStream = Stream<Assignment>;
    async fn place(&self, r: Request<BuildRequest>) -> Result<Response<Self::PlaceStream>, Status> {
        self.authenticate(&r, true)?;
        self.validate(r.get_ref())?;
        self.assign(r.into_inner()).await
    }

    type ExecuteStream = Stream<BuildEvent>;
    async fn execute(
        &self,
        r: Request<tonic::Streaming<BuildInput>>,
    ) -> Result<Response<Self::ExecuteStream>, Status> {
        self.authenticate(&r, false)?;
        self.accept(r.into_inner()).await
    }
}

pub fn build_hook() -> Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(hook::run())
}

pub(crate) async fn drain(limit: Duration) -> Result<()> {
    let file = Node::default().base.join("active-builds.lock");
    let start = tokio::time::Instant::now();
    while crate::util::Lock::try_exclusive(&file)?.is_none() {
        if start.elapsed() >= limit {
            eprintln!("build drain deadline reached after {limit:?}");
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Ok(())
}

pub fn capacity(cores: Option<usize>) -> Result<()> {
    let ((cpus, memory), hold) = crate::ci::remote_capacity(cores)?;
    println!("{cpus} {memory}");
    std::io::stdout().flush()?;
    if let Some(_lease) = hold {
        let _ = std::io::stdin().read(&mut [0u8])?;
    }
    Ok(())
}

pub fn worker(root: &str) -> Result<()> {
    crate::linux::private_mount_namespace()?;
    let _group = crate::service::enter_worker(root)?;
    let value = crate::native::call(17, Path::new(LOCAL), &crate::util::read_stdin()?)?;
    if let Some(failure) = value["failure"].as_str() {
        eprintln!("{failure}");
        std::process::exit(100);
    }
    Ok(())
}
