use futures::stream::StreamExt;
use std::{
    collections::HashMap, error::Error, future::pending, net::Ipv4Addr, ops::Not, sync::Arc,
    time::Duration,
};
use tokio::{
    select, spawn,
    sync::{RwLock, oneshot, watch},
    task::AbortHandle,
    time::{Instant, sleep_until},
};
use wifi_p2p::{ConnectionState, PeerInfo};
use zbus::{
    Connection, connection,
    fdo::ObjectManager,
    interface,
    zvariant::{ObjectPath, OwnedObjectPath, OwnedValue},
};

use dbus_interfaces::{self as codegen};

mod ble;
mod utils;
mod wifi_p2p;

use utils::Requests;

const UUID_SERVICE: &str = "a15e82d4-7149-48a9-bca0-000000000000";
const UUID_READ: &str = "a15e82d4-7149-48a9-bca0-000000000001";
const UUID_WIFI_START_FIND: &str = "a15e82d4-7149-48a9-bca0-000000000002";

const BLE_MTU: u16 = 1024;

const WIFI_P2P_TIMEOUT: u64 = 15;

const MAC_TO_IP_SUFFIX_MASK: u16 = 0x1721;

const CHECK_LIVENESS_PORT: u16 = 17435;
const CHECK_LIVENESS_PAYLOAD: &[u8] = b"alive";
const CHECK_LIVENESS_PERIOD: Duration = Duration::from_secs(1);
const CHECK_LIVENESS_TIMEOUT: Duration = Duration::from_secs(5);

fn parse_mac(input: &str) -> Option<[u8; 6]> {
    let mut array = [0u8; 6];

    if !input.is_ascii() {
        return None;
    }

    if input.len() != 17 {
        return None;
    }

    array
        .iter_mut()
        .zip(input.split([':', '-', '_']))
        .try_for_each::<_, Option<()>>(|(b, s)| {
            *b = u8::from_str_radix(s, 16).ok()?;
            Some(())
        })?;

    Some(array)
}

fn calc_link_ip(mac: &str) -> Option<Ipv4Addr> {
    let parsed_mac = parse_mac(mac)?;
    let mask = u16::from_le_bytes(parsed_mac[4..6].try_into().unwrap()) ^ MAC_TO_IP_SUFFIX_MASK;
    let bits = u32::from_be_bytes([169, 254, (mask >> 8) as u8, mask as u8]);
    Some(Ipv4Addr::from_bits(bits))
}

fn to_path(path: &str) -> OwnedObjectPath {
    ObjectPath::from_str_unchecked(path).into()
}

#[derive(Debug, Clone)]
struct NmP2pDevice {
    nm_device: OwnedObjectPath,
    nm_interface: String,
    mac: String,
}

struct ContextInner {
    services: OwnedObjectPath,
    service0: OwnedObjectPath,
    char0: OwnedObjectPath,
    advertize: OwnedObjectPath,

    conn: Connection,
    trackers: RwLock<HashMap<OwnedObjectPath, AbortHandle>>,

    default_nm_device: RwLock<Option<NmP2pDevice>>,

    /// Request wifi-p2p peer discovery.
    /// Key is an upper case mac address of a wifi-p2p device
    req: Requests<String, oneshot::Sender<wifi_p2p::PeerInfo>>,
    /// Store peers that already have an initiated session
    /// Key is an upper case mac address of a wifi-p2p device
    mandate: Requests<String, Instant>,
}

type Context = Arc<ContextInner>;

pub struct Service {}

#[interface(name = "zbus_bt.Test", proxy(gen_blocking = false))]
impl Service {
    fn initiate(&self, _mac: String, _options: HashMap<String, OwnedValue>) {
        todo!();
    }

    #[zbus(property)]
    fn connections(&self) -> Vec<HashMap<String, String>> {
        let mut map = HashMap::new();
        map.insert("wifi-p2p-mac".into(), "FE:...".into());

        vec![map]
    }
}

const SCAN_TIMEOUT: Duration = Duration::from_secs(20);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);
const RECONNECT_TIMEOUT: Duration = CONNECT_TIMEOUT;
const PING_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy)]
pub struct InitiateParams {
    pub skip_discovery: bool,
    pub check_udp_liveness: bool,
}

impl InitiateParams {
    fn new() -> Self {
        Self {
            skip_discovery: false,
            check_udp_liveness: true,
        }
    }
}

async fn initiate_inner(
    ctx: Context,
    mac: String,
    params: InitiateParams,
) -> Result<(), Box<dyn Error>> {
    let mut timeout = Instant::now() + SCAN_TIMEOUT;

    if !ctx
        .mandate
        .insert_or_update(mac.clone(), timeout, |t| *t = (*t).max(timeout))
        .await
    {
        return Ok(());
    }
    scopeguard::defer!(ctx.mandate.spawn_remove(&mac));

    let info = if params.skip_discovery {
        match ctx.default_nm_device.read().await.clone() {
            Some(nm_device) => PeerInfo::new(nm_device, mac.clone()).unwrap(),
            None => {
                println!("A default device to use hasn't been found yet");
                return Ok(());
            }
        }
    } else {
        let (tx, mut rx) = oneshot::channel();
        if !ctx.req.insert_or_update(mac.clone(), tx, |_| {}).await {
            println!("Oops, discovery requests already exists for {mac:?}");
            return Ok(());
        }
        scopeguard::defer!(ctx.req.spawn_remove(&mac));

        loop {
            select! {
                _ = sleep_until(timeout) => {},
                info = &mut rx => {
                    let Ok(info) = info else { return Ok(()) };
                    break info
                },
            };

            if let Some(new_timeout) = ctx.mandate.peek_map().read().await.get(&mac) {
                if timeout < *new_timeout {
                    timeout = *new_timeout;
                    continue;
                }
            }

            println!("Didn't discovered the peer in time");
            return Ok(());
        }
    };

    // TODO: ensure connection isn't repeated
    let nm_settings = match wifi_p2p::create_connection(&ctx, &info).await {
        Ok(s) => s,
        Err(err) => {
            println!("failed to register a new connection: {err:?}");
            return Ok(());
        }
    };

    scopeguard::defer!(spawn({
        let ctx = ctx.clone();
        let nm_settings = nm_settings.clone();
        async move {
            let _ = wifi_p2p::delete_connection(&ctx, &nm_settings).await;
        }
    }););

    let dev = codegen::device::DeviceProxy::new(&ctx.conn, &info.nm_device.nm_device).await?;
    let nm_active_conn = dev.active_connection().await?;

    let conn = codegen::active::ActiveProxy::new(&ctx.conn, nm_active_conn).await?;
    if conn.connection().await? != nm_settings {
        println!("p2p device active connection isn't ours");
        return Ok(());
    }

    let (tx, mut conn_rx) = watch::channel(ConnectionState::Activating);

    let mut handle_nm = spawn({
        async move {
            let mut state = conn.receive_state_changed().await;
            while let Some(res) = state.next().await {
                let state = match res.get().await {
                    Ok(s) => ConnectionState::from_value(s),
                    Err(err) => {
                        println!("Failed to get connection: {err:?}");
                        return;
                    }
                };

                println!("{:?}: {state:?}", conn.inner().path());
                let Ok(_) = tx.send(state) else { return };
            }
        }
    });

    let timeout = Instant::now() + CONNECT_TIMEOUT;

    println!("ASD1");
    select! {
        _ = &mut handle_nm => {
            println!("Connection monitor terminated unexpectedly");
            return Ok(())
        },
        _ = sleep_until(timeout) => {
            println!("Connection setup timed out");
            return Ok(());
        },
        res = conn_rx.wait_for(|s| *s != ConnectionState::Activating) => {
            let Ok(state) = res else { return Ok(()) };
            if *state != ConnectionState::Activated {
                println!("Connection failed to start");
                return Ok(());
            }
        }
    }
    println!("ASD");

    let ifname = dev.ip_interface().await?;
    let mut ping_timeout = Some(Instant::now() + PING_TIMEOUT);
    let mut conn_timeout = None;

    let (addr_tx, mut ping_rx) = watch::channel(false);
    let mut handle_udp = spawn({
        async move {
            if let Err(err) = wifi_p2p::udp_ping_liveness(&ifname, info.remote_addr, addr_tx).await
            {
                println!("Failed to get connection: {err:?}");
            }
        }
    });

    loop {
        select! {
            _ = &mut handle_udp => {
                println!("Udp ping died");
                return Ok(());
            }
            _ = &mut handle_nm => {
                println!("nm connection handle died");
                return Ok(());
            }
            _ = async { sleep_until(ping_timeout.unwrap()).await },
                if params.check_udp_liveness && ping_timeout.is_some()
            => {
                println!("udp ping timed out");
                return Ok(());
            }
            res = ping_rx.changed(), if conn_timeout.is_none() => {
                let Ok(_) = res else { return Ok(()) };
                if *ping_rx.borrow_and_update() {
                    ping_timeout = None;
                } else if ping_timeout.is_none() {
                    ping_timeout = Some(Instant::now() + PING_TIMEOUT);
                }
            }
            _ = async { sleep_until(conn_timeout.unwrap()).await }, if conn_timeout.is_some() => {
                println!("Didn't reconnect in time: {:?}", *conn_rx.borrow());
                return Ok(());
            }
            res = conn_rx.changed() => {
                let Ok(_) = res else { return Ok(()) };
                if *conn_rx.borrow_and_update() == ConnectionState::Activated {
                    conn_timeout = None;
                    ping_timeout = ping_rx.borrow().not().then(|| Instant::now() + PING_TIMEOUT);
                } else if conn_timeout.is_none() {
                    conn_timeout = Some(Instant::now() + RECONNECT_TIMEOUT);
                    ping_timeout = None;
                }
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let services = to_path("/srv");
    let service0 = to_path("/srv/service0");
    let char0 = to_path("/srv/service0/char0");
    let char1 = to_path("/srv/service0/char1");

    let advertize = to_path("/adv");

    let session = connection::Builder::session()?
        .serve_at("/", Service {})?
        .build()
        .await?;

    session.request_name("zbus.bt").await?;

    let conn = connection::Builder::system()?
        .serve_at(&advertize, ble::Advertize {})?
        .serve_at(&services, ObjectManager)?
        .serve_at(&service0, ble::Service {})?
        .serve_at(
            &char0,
            ble::Reader {
                service: service0.clone(),
            },
        )?
        .serve_at(
            &char1,
            ble::CharWIfiFind {
                service: service0.clone(),
            },
        )?
        .build()
        .await?;

    let ctx = Arc::new(ContextInner {
        services,
        service0,
        char0,
        advertize,

        conn,
        trackers: Default::default(),
        req: Requests::new(),
        mandate: Requests::new(),
        default_nm_device: Default::default(),
    });

    // TODO: expose initiated sessions and connected peers via dbus
    // TODO: send notification about changes in local properties
    // {
    //     let iface_ref = session.object_server().interface::<_, Service>("").await?;
    //     let iface = iface_ref.get_mut().await;
    //     iface
    //         .connections_changed(iface_ref.signal_emitter())
    //         .await?;
    // }

    // Spawn a task monitoring network manager devices
    spawn({
        let ctx = ctx.clone();
        async move {
            let res = wifi_p2p::watch_nm_devices(ctx.clone()).await;
            println!("{res:?}");
        }
    });

    // Initiate a connection with a wifi-p2p peer (no ble involved)
    let mut params = InitiateParams::new();
    params.check_udp_liveness = false;
    let res = initiate_inner(ctx.clone(), "11:22:33:44:55:66".into(), params).await;
    println!("Connection attempt: {res:?}");

    // // BLE related functionality, might be partially broken
    //
    // // Watch ble objects getting removed (needed for aborting associated tasks)
    // let ctx = ctx.clone();
    // spawn(async move {
    //     let obj = zbus::fdo::ObjectManagerProxy::new(&ctx.conn, "org.bluez", "/")
    //         .await
    //         .unwrap();
    //     let mut stream = obj.receive_interfaces_removed().await.unwrap();
    //
    //     while let Some(res) = stream.next().await {
    //         let args = res.args().unwrap();
    //         if !ble::is_peer(&args.object_path) {
    //             continue;
    //         }
    //         if let Some((_, handle)) = ctx.trackers.write().await.remove_entry(&args.object_path) {
    //             handle.abort();
    //         }
    //     }
    // });
    //
    // let obj = zbus::fdo::ObjectManagerProxy::new(&ctx.conn, "org.bluez", "/").await?;
    // let mut stream = obj.receive_interfaces_added().await?;
    //
    // for (dev, v) in obj.get_managed_objects().await? {
    //     ble::try_register_adapter(&ctx, dev.as_ref()).await?;
    //     ble::try_add_peer(&ctx, dev.as_ref()).await?;
    // }
    //
    // while let Some(res) = stream.next().await {
    //     let zbus::fdo::InterfacesAddedArgs {
    //         object_path: dev, ..
    //     } = res.args()?;
    //
    //     ble::try_register_adapter(&ctx, dev.as_ref()).await?;
    //     ble::try_add_peer(&ctx, dev.as_ref()).await?;
    // }

    pending::<()>().await;

    Ok(())
}
