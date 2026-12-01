//! Filesystem-owning temporary objects are dropped on the blocking pool.
pub struct BlockingDrop<T: Send + 'static>(Option<T>);
impl<T: Send + 'static> BlockingDrop<T> {
    pub fn new(value: T) -> Self {
        Self(Some(value))
    }
    pub async fn close(mut self) {
        if let Some(value) = self.0.take() {
            let _ = tokio::task::spawn_blocking(move || drop(value)).await;
        }
    }
}
impl<T: Send + 'static> std::ops::Deref for BlockingDrop<T> {
    type Target = T;
    fn deref(&self) -> &T {
        self.0.as_ref().expect("live temporary")
    }
}
impl<T: Send + 'static> Drop for BlockingDrop<T> {
    fn drop(&mut self) {
        if let Some(value) = self.0.take() {
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                runtime.spawn_blocking(move || drop(value));
            } else {
                drop(value);
            }
        }
    }
}
