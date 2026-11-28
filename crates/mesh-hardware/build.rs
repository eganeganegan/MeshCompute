fn main() {
    println!("cargo:rerun-if-changed=src/apple.m");
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        cc::Build::new()
            .file("src/apple.m")
            .flag("-fobjc-arc")
            .compile("mesh_apple");
        for framework in ["Foundation", "Metal", "IOKit", "CoreFoundation"] {
            println!("cargo:rustc-link-lib=framework={framework}");
        }
    }
}
