use std::{
    collections::{HashMap, hash_map::Entry},
    hash::Hash,
    sync::Arc,
};
use tokio::{
    sync::{RwLock, watch},
    task::{AbortHandle, JoinHandle},
};

pub trait AbortOnDrop {
    fn abort_on_drop(self) -> AbortOnDropImpl;
}

impl AbortOnDrop for AbortHandle {
    fn abort_on_drop(self) -> AbortOnDropImpl {
        AbortOnDropImpl { handle: self }
    }
}

impl<T> AbortOnDrop for JoinHandle<T> {
    fn abort_on_drop(self) -> AbortOnDropImpl {
        AbortOnDropImpl {
            handle: self.abort_handle(),
        }
    }
}

pub struct AbortOnDropImpl {
    handle: AbortHandle,
}

impl Drop for AbortOnDropImpl {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

pub struct Requests<K, V> {
    r: watch::Receiver<bool>,
    t: watch::Sender<bool>,
    d: Arc<RwLock<HashMap<K, V>>>,
}

impl<K, V> Clone for Requests<K, V> {
    fn clone(&self) -> Self {
        Self {
            r: self.r.clone(),
            t: self.t.clone(),
            d: self.d.clone(),
        }
    }
}

impl<
    K: Sized + Clone + Hash + Eq + PartialEq + Send + Sync + 'static,
    V: Sized + Send + Sync + 'static,
> Requests<K, V>
{
    pub fn new() -> Self {
        let (t, r) = watch::channel(false);
        Self {
            r,
            t,
            d: Default::default(),
        }
    }

    pub async fn wait_for_not_empty(&mut self) {
        self.r.wait_for(|v| *v).await.unwrap();
    }

    pub async fn insert_or_update(&self, k: K, v: V, update: impl FnOnce(&mut V)) -> bool {
        let mut lock = self.d.write().await;
        self.t.send(true).unwrap();
        let ent = lock.entry(k);

        match ent {
            Entry::Vacant(ent) => {
                ent.insert(v);
                true
            }
            Entry::Occupied(mut ent) => {
                (update)(ent.get_mut());
                false
            }
        }
    }

    pub async fn remove(&self, k: &K) -> Option<V> {
        let mut lock = self.d.write().await;
        let v = lock.remove(k);
        self.t.send(!lock.is_empty()).unwrap();
        v
    }

    pub fn peek_map(&self) -> &RwLock<HashMap<K, V>> {
        &self.d
    }

    pub fn spawn_remove(&self, k: &K) {
        let r = self.clone();
        let k = k.clone();
        tokio::spawn(async move {
            r.remove(&k).await;
        });
    }
}
