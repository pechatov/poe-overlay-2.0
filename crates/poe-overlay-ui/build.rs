fn main() {
    // gtk4-layer-shell requires libgtk4-layer-shell to be loaded before libwayland-client.
    // Force the linker to keep DT_NEEDED for gtk4-layer-shell-0 early in link order.
    println!("cargo:rustc-link-arg=-Wl,--no-as-needed");
    println!("cargo:rustc-link-arg=-lgtk4-layer-shell");
    println!("cargo:rustc-link-arg=-Wl,--as-needed");
}
