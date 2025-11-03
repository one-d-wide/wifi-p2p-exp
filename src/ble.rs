use futures::stream::StreamExt;
use std::{collections::HashMap, error::Error};
use tokio::{select, spawn};
use zbus::{
    interface,
    zvariant::{ObjectPath, OwnedObjectPath, OwnedValue},
};

use crate::{BLE_MTU, Context, UUID_READ, UUID_SERVICE, UUID_WIFI_START_FIND, codegen};

pub struct Service {}

#[interface(name = "org.bluez.GattService1")]
impl Service {
    #[zbus(property, name = "UUID")]
    fn uuid(&self) -> String {
        UUID_SERVICE.to_string()
    }

    #[zbus(property)]
    fn primary(&self) -> bool {
        true
    }
}

pub struct Advertize {}

#[interface(name = "org.bluez.LEAdvertisement1")]
impl Advertize {
    #[zbus(property)]
    fn r#type(&self) -> String {
        "peripheral".to_string()
    }

    #[zbus(property, name = "ServiceUUIDs")]
    fn service_uuids(&self) -> Vec<String> {
        vec![UUID_SERVICE.to_string()]
    }

    // #[zbus(property)]
    // fn discoverable() ->bool {
    //     true
    // }
}

fn path_to_mac(path: &ObjectPath<'_>) -> Option<String> {
    let dev = path.to_string();
    let (_, dev) = dev.rsplit_once("/")?;
    let dev = dev.strip_prefix("dev_")?;
    Some(dev.to_string().replace("_", ":"))
}

pub struct Reader {
    pub service: OwnedObjectPath,
}

#[interface(name = "org.bluez.GattCharacteristic1")]
impl Reader {
    fn read_value(&self, options: HashMap<String, OwnedValue>) -> Vec<u8> {
        let Some(dev) = options.get("device") else {
            return Vec::new();
        };
        // let Ok(dev) = dev.try_into() else {
        //     return Vec::new();
        // };
        //
        // let Some(dev) = path_to_mac(dev) else {
        //     return Vec::new();
        // };

        println!("Read from {:?}", dev);
        b"Hello, world!".into()
    }

    // fn write_value(&self, options: HashMap<String, OwnedValue>) -> zbus::Result<()>;

    #[zbus(property, name = "UUID")]
    fn uuid(&self) -> String {
        UUID_READ.to_string()
    }

    #[zbus(property)]
    fn service(&self) -> OwnedObjectPath {
        self.service.clone()
    }

    #[zbus(property)]
    fn flags(&self) -> Vec<String> {
        // vec!["read".into()]
        vec!["encrypt-authenticated-read".into()]
    }

    #[zbus(property, name = "MTU")]
    fn mtu(&self) -> u16 {
        BLE_MTU
    }
}

pub struct CharWIfiFind {
    pub service: OwnedObjectPath,
}

#[interface(name = "org.bluez.GattCharacteristic1")]
impl CharWIfiFind {
    fn write_value(&self, options: HashMap<String, OwnedValue>) -> Vec<u8> {
        let Some(dev) = options.get("device") else {
            return Vec::new();
        };
        let Ok(dev) = dev.try_into() else {
            return Vec::new();
        };

        let Some(dev_addr) = path_to_mac(dev) else {
            return Vec::new();
        };

        println!("Received wifi-start-find from {dev_addr:?}");

        // TODO: initiate a connection

        Vec::new()
    }

    #[zbus(property, name = "UUID")]
    fn uuid(&self) -> String {
        UUID_WIFI_START_FIND.to_string()
    }

    #[zbus(property)]
    fn service(&self) -> OwnedObjectPath {
        self.service.clone()
    }

    #[zbus(property)]
    fn flags(&self) -> Vec<String> {
        vec!["encrypt-authenticated-read".into()]
    }

    #[zbus(property, name = "MTU")]
    fn mtu(&self) -> u16 {
        BLE_MTU
    }
}

pub async fn try_register_adapter(
    ctx: &Context,
    dev: ObjectPath<'_>,
) -> Result<(), Box<dyn Error>> {
    let Some(dev_name) = dev.strip_prefix("/org/bluez/") else {
        return Ok(());
    };
    if dev_name.contains("/") {
        return Ok(());
    }

    let attr = codegen::gatt_manager1::GattManager1Proxy::new(&ctx.conn, &dev).await?;
    attr.register_application(&ctx.services, HashMap::new())
        .await?;

    let adv = codegen::advertisement_monitor_manager1::AdvertisementMonitorManager1Proxy::new(
        &ctx.conn, &dev,
    )
    .await?;
    adv.register_monitor(&ctx.advertize).await?;

    println!("Attached to {dev:?}");

    Ok(())
}

pub fn is_peer(dev: &ObjectPath<'_>) -> bool {
    // Peer device object looks like: /org/bluez/hci0/dev_00_11_22_33_44_55
    let Some(rest) = dev.strip_prefix("/org/bluez/") else {
        return false;
    };
    let Some((_dev_name, addr)) = rest.split_once("/") else {
        return false;
    };
    if !addr.starts_with("dev") || addr.contains("/") {
        return false;
    }
    true
}

pub async fn try_add_peer(ctx: &Context, dev: ObjectPath<'_>) -> Result<(), Box<dyn Error>> {
    if !is_peer(&dev) {
        return Ok(());
    }

    let handle = {
        let ctx = ctx.clone();
        let dev: OwnedObjectPath = dev.clone().into();
        spawn(async move {
            let attr = codegen::device1::Device1Proxy::new(&ctx.conn, &dev).await?;

            println!("scanning {dev:?}");

            let mut uuids_changed = attr.receive_uuids_changed().await;
            let mut conn_status = attr.receive_connected_changed().await;

            loop {
                select! {
                    res = conn_status.next() => {
                        if res.is_none() { break };
                        println!("Conn status changed: {dev:?}");
                    }
                    res = uuids_changed.next() => {
                        if res.is_none() { break };
                        println!("UUIDS changed: {dev:?}");
                    }
                }

                if !attr.connected().await? {
                    println!("Device not connected: {:?}", dev);
                    continue;
                }
                if !attr.uuids().await?.iter().any(|uuid| uuid == UUID_SERVICE) {
                    println!("Device doesn't have the service: {:?}", dev);
                    continue;
                }

                println!("Found matching device {:?}", dev);
            }

            zbus::Result::Ok(())
        })
    };

    if let Some(old) = ctx
        .trackers
        .write()
        .await
        .insert(dev.clone().into(), handle.abort_handle())
    {
        old.abort();
    }

    Ok(())
}
