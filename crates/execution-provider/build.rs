fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/protocol.proto");
    let descriptor = protox::compile(["proto/protocol.proto"], ["proto"])?;
    prost_build::Config::new()
        .bytes(["."])
        // This template documents shared field numbers and has no frame tag.
        .type_attribute("NotificationTemplate.id", "#[allow(dead_code)]")
        .type_attribute("NotificationTemplate.result", "#[allow(dead_code)]")
        .type_attribute("NotificationTemplate", "#[allow(dead_code)]")
        .skip_debug(["."])
        .compile_fds(descriptor)?;
    Ok(())
}
