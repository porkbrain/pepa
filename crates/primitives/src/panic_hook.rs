/// Installs a panic hook that prints the panic and aborts the process.
///
/// Tokio catches task panics and `std` isolates thread panics, which would
/// leave a broken service running without processing commands or connections.
/// Call before starting threads or a Tokio runtime.
pub fn abort_on_panic() {
    let log_panic = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        log_panic(info);
        std::process::abort();
    }));
}
