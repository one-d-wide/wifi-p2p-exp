use futures::stream::StreamExt;
use std::{
    collections::HashMap,
    error::Error,
    ffi::CStr,
    io,
    net::{IpAddr, Ipv4Addr},
    time::Duration,
};
use tokio::{
    net::UdpSocket,
    select, spawn,
    sync::{mpsc, watch},
    time::Instant,
};
use zbus::zvariant::{ObjectPath, OwnedObjectPath, Value};

use crate::{
    CHECK_LIVENESS_PAYLOAD, CHECK_LIVENESS_PERIOD, CHECK_LIVENESS_PORT, CHECK_LIVENESS_TIMEOUT,
    Context, NmP2pDevice, WIFI_P2P_TIMEOUT, calc_link_ip, codegen, utils::AbortOnDrop,
};

macro_rules! make_nm_settings {
    // My god, zbus apis are terribly designed
    (l3 $out:ident = { $( $k:literal : $v:tt , )* }) => {
        let mut out = HashMap::new();
        $(
            let mut _val3;
            make_nm_settings!(l3 _val3 = $v);
            out.insert($k.to_string(), _val3.clone());
        )*
        $out = Value::new(out);
        let $out = &$out;
    };
    (l2 $out:ident = { $( $k:literal : $v:tt , )* }) => {
        $out = HashMap::new();
        $(
            let mut _val2;
            make_nm_settings!(l3 _val2 = $v);
            $out.insert($k, _val2);
        )*
    };
    ($out:ident = { $( $k:literal : $v:tt , )* }) => {
        $out = HashMap::new();
        $(
            let mut _val1;
            make_nm_settings!(l2 _val1 = $v);
            $out.insert($k, _val1);
        )*
    };
    (l3 $out:ident = [ { $( $k:literal : $v:tt , )* } ]) => {
        let mut vec = Vec::new();
        let mut out = HashMap::new();
        $(
            let mut _val3;
            make_nm_settings!(l3 _val3 = $v);
            out.insert($k.to_string(), _val3.clone());
        )*
        // NetworkManager is a fucking joke
        vec.push(out);
        $out = Value::new(vec);
        let $out = &$out;
    };
    // ($level:ident $out:ident = [ $( $v:tt $(,)? )* ]) => {
    //     let mut vec = Vec::new();
    //     $(
    //         let mut _val;
    //         make_map!(l3 _val = $v);
    //         vec.push(_val.clone());
    //     )*
    //     $out = Value::new(vec);
    //     let $out = &$out;
    // };
    ($_:ident $out:ident = $v:expr) => {
        $out = Value::new($v);
        let $out = &$out;
    };
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionState {
    Unknown = 0,
    Activating = 1,
    Activated = 2,
    Deactivating = 3,
    Deactivated = 4,
}

impl ConnectionState {
    pub fn from_value(value: u32) -> Self {
        match value {
            1 => Self::Activating,
            2 => Self::Activated,
            3 => Self::Deactivating,
            4 => Self::Deactivated,
            _ => Self::Unknown,
        }
    }
}

pub struct PeerInfo {
    pub nm_device: NmP2pDevice,
    pub self_addr: IpAddr,
    pub remote_mac: String,
    pub remote_addr: IpAddr,
}

impl PeerInfo {
    pub fn new(nm_device: NmP2pDevice, remote_mac: String) -> Option<Self> {
        let self_addr = calc_link_ip(&nm_device.mac)?.into();
        let remote_addr = calc_link_ip(&remote_mac)?.into();
        Some(PeerInfo {
            nm_device,
            self_addr,
            remote_mac,
            remote_addr,
        })
    }
}

async fn renew_p2p_scan(ctx: Context, path: OwnedObjectPath) {
    let mut scan_needed_rx = ctx.req.clone();

    let mut next = tokio::time::interval(Duration::from_secs(WIFI_P2P_TIMEOUT / 2));

    let mut opts = HashMap::new();
    let timeout = Value::new(WIFI_P2P_TIMEOUT as i32);
    opts.insert("timeout", &timeout);

    let Ok(dev) = codegen::wifi_p2p::WifiP2PProxy::new(&ctx.conn, path).await else {
        return;
    };

    loop {
        scan_needed_rx.wait_for_not_empty().await;

        println!("Renewing a scan...");
        if let Err(err) = dev.start_find(opts.clone()).await {
            println!("Error: {err:?}");
        }

        next.tick().await;
    }
}

pub async fn watch_nm_device(
    ctx: Context,
    path: OwnedObjectPath,
    peers_tx: Option<mpsc::Sender<Vec<OwnedObjectPath>>>,
    associated_mac: String,
) -> Result<(), Box<dyn Error>> {
    let dev = codegen::device::DeviceProxy::new(&ctx.conn, &path).await?;
    // let self_mac = dev.hw_address().await?; // Isn't set until connection is established
    let self_mac = associated_mac;
    let interface = dev.interface().await?;

    let nm_device = NmP2pDevice {
        nm_device: path.clone(),
        nm_interface: interface.clone(),
        mac: self_mac.clone(),
    };

    dbg!(&self_mac);

    let dev = codegen::wifi_p2p::WifiP2PProxy::new(&ctx.conn, &path).await?;
    let mut peers_changed = dev.receive_peers_changed().await;

    let scanner = spawn(renew_p2p_scan(ctx.clone(), path.clone())).abort_handle();
    scopeguard::defer!(scanner.abort());

    let mut scan = ctx.req.clone();
    while let Some(res) = peers_changed.next().await {
        if scanner.is_finished() {
            return Ok(());
        }

        scan.wait_for_not_empty().await;

        let peers = res.get().await?;
        println!("{:?} {:?}", res.name(), peers);

        for peer_path in &peers {
            // TODO: don't error if peer is missing
            let peer = codegen::wifi_p2ppeer::WifiP2PPeerProxy::new(&ctx.conn, peer_path).await?;

            let addr = peer.hw_address().await?;
            println!("Wifi p2p peer: {addr:?} {peer_path:?}");

            if let Some(tx) = scan.remove(&addr).await {
                println!("GOTCHA: {addr:?}");

                let remote_mac = peer.hw_address().await?;
                let _ = tx.send(PeerInfo::new(nm_device.clone(), remote_mac.clone()).unwrap());
            }
        }

        if let Some(tx) = &peers_tx {
            tx.send(peers).await?;
        }
    }

    Ok(())
}

pub async fn watch_nm_devices(ctx: Context) -> Result<(), Box<dyn Error>> {
    let mut harness = HashMap::new();
    let nm = codegen::network_manager::NetworkManagerProxy::new(&ctx.conn).await?;

    let mut wifi_mac = None;

    let mut devs_changed = nm.receive_devices_changed().await;
    while let Some(res) = devs_changed.next().await {
        let devs = res.get().await?;
        harness.retain(|dev, _| devs.contains(dev));

        let mut default_device_needed = match &*ctx.default_nm_device.read().await {
            Some(NmP2pDevice { nm_device, .. }) => !devs.contains(nm_device),
            None => true,
        };

        for path in devs {
            if harness.contains_key(&path) {
                continue;
            }

            let wifi_dev = codegen::wireless::WirelessProxy::new(&ctx.conn, &path).await?;
            if let Ok(mac) = wifi_dev.perm_hw_address().await {
                wifi_mac = Some(mac);
            };

            let p2p_dev = codegen::wifi_p2p::WifiP2PProxy::new(&ctx.conn, &path).await?;
            let Ok(_) = p2p_dev.peers().await else {
                continue;
            };

            println!("Found wifi p2p device {path:?}");

            // Workaround a bug in nm when mac address isn't assigned to an unconnected p2p interface
            let Some(assoc_mac) = &wifi_mac else {
                println!("couldn't find a mac: no regular wifi device before the p2p one");
                continue;
            };

            if default_device_needed {
                println!("Updating default device with {path:?}");
                let nm_dev = codegen::device::DeviceProxy::new(&ctx.conn, &path).await?;
                let dev = NmP2pDevice {
                    nm_device: path.clone(),
                    nm_interface: nm_dev.interface().await?,
                    mac: assoc_mac.clone(),
                };
                ctx.default_nm_device.write().await.replace(dev);
                default_device_needed = false;
            }

            harness.insert(
                path.clone(),
                spawn({
                    let ctx = ctx.clone();
                    let path = path.clone();
                    let assoc_mac = assoc_mac.clone();
                    async move {
                        if let Err(err) = watch_nm_device(ctx, path, None, assoc_mac.clone()).await
                        {
                            println!("Error: {err:?}");
                        }
                    }
                })
                .abort_on_drop(),
            );
        }
    }

    Ok(())
}

pub async fn create_connection(
    ctx: &Context,
    info: &PeerInfo,
) -> Result<OwnedObjectPath, Box<dyn Error>> {
    let proxy = codegen::settings::SettingsProxy::new(&ctx.conn).await?;

    let username = get_user_name()?;

    let ipv4_bits = match info.remote_addr {
        IpAddr::V4(addr) => addr.to_bits().to_be(),
        _ => todo!(),
    };

    let mut settings;
    make_nm_settings! {
        settings = {
            "connection": {
                "id": "conn",
                "type": "wifi-p2p",
                "permissions": (vec![format!("user:{username}:")]),
                "interface-name": (&info.nm_device.nm_interface),
            },
            "wifi-p2p": {
                "peer": (&info.remote_mac),
            },
            "ipv4": {
                "method": "manual",
                "address-data": [{
                    "address": (format!("{}", info.self_addr)),
                    "prefix": 32u32,
                }],
                "routes": (vec![
                    // all u32: address, prefix, gateway, mark
                    vec![ipv4_bits, 32u32, 0u32, 0u32],
                ]),
            },
            // "ipv4": {
            //     // link-local is nice, but getting the address of the peer is just a pain
            //     // in the ass, especially if firewall blocks broadcast packets.
            //     "method": "link-local",
            // },
            "ipv6": {
                "method": "disabled",
            },
        }
    };

    let (path, opts) = proxy
        .add_connection2(
            settings,
            0x2, // 0x2 means in-memory
            HashMap::new(),
        )
        .await?;

    println!("{path:?} {opts:?}");

    Ok(path)
}

pub async fn delete_connection(
    ctx: &Context,
    nm_settings: &ObjectPath<'_>,
) -> Result<(), Box<dyn Error>> {
    let proxy = codegen::connection::ConnectionProxy::new(&ctx.conn, nm_settings).await?;

    proxy.delete().await?;

    Ok(())
}

pub async fn udp_ping_liveness(
    ifname: &str,
    remote_addr: IpAddr,
    tx: watch::Sender<bool>,
) -> Result<(), Box<dyn Error>> {
    let sock = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, CHECK_LIVENESS_PORT)).await?;
    sock.bind_device(Some(ifname.as_bytes()))?;

    sock.connect((remote_addr, CHECK_LIVENESS_PORT)).await?;

    let mut buf = Box::new([0u8; 64]);
    let mut next = tokio::time::interval(CHECK_LIVENESS_PERIOD);
    let mut last_ack = None;

    loop {
        select! {
            res = sock.recv(&mut buf[..]) => {
                let read = res?;
                println!("Recv liveness: {:?}", String::from_utf8_lossy(&buf[..read]));

                let Ok(_) = tx.send(true) else { return Ok(()); };
                println!("asd");
                last_ack = Some(Instant::now());
            }
            _ = next.tick() => {
                if tx.is_closed() {
                    return Ok(());
                }

                if let Some(ack) = last_ack {
                    if ack.elapsed() >= CHECK_LIVENESS_TIMEOUT {
                        let Ok(_) = tx.send(false) else { return Ok(()); };
                        last_ack = None;
                    }
                }
                println!("Sending liveness");
                if let Err(err) = sock.send(CHECK_LIVENESS_PAYLOAD).await {
                    println!("Err sending liveness: {err:?}");
                }
            }
        }
    }
}

fn get_user_name() -> io::Result<String> {
    unsafe {
        let passwd = libc::getpwuid(libc::getuid())
            .as_ref()
            .ok_or_else(|| io::Error::last_os_error())?;

        CStr::from_ptr(passwd.pw_name)
            .to_str()
            .map(|s| s.to_string())
            .map_err(|_| io::Error::other("User name is not valid utf8"))
    }
}
