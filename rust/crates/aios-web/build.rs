use std::{env, fs, io, path::Path};

fn collect(root: &Path, current: &Path, entries: &mut Vec<String>) -> io::Result<()> {
    let mut children = fs::read_dir(current)?.collect::<Result<Vec<_>, _>>()?;
    children.sort_by_key(|entry| entry.file_name());
    for entry in children {
        let path = entry.path();
        let kind = entry.file_type()?;
        if kind.is_dir() {
            collect(root, &path, entries)?;
        } else if kind.is_file() {
            let media = match path.extension().and_then(|name| name.to_str()) {
                Some("css") => "text/css",
                Some("js") => "application/javascript",
                Some("woff2") => "font/woff2",
                Some("woff") => "font/woff",
                Some("ttf") => "font/ttf",
                _ => continue,
            };
            let name = path
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            entries.push(format!(
                "(\"/static/{name}\", {media:?}, include_bytes!({path:?}) as &[u8]),"
            ));
        }
    }
    Ok(())
}

fn main() -> io::Result<()> {
    let root = fs::canonicalize("../../../runtime/static")?;
    println!("cargo:rerun-if-changed={}", root.display());
    let mut entries = Vec::new();
    collect(&root, &root, &mut entries)?;
    let generated = Path::new(&env::var_os("OUT_DIR").unwrap()).join("static_assets.rs");
    fs::write(generated, format!("&[{}]", entries.join("\n")))
}
