//! Bounded DOCX extraction. PDF extraction uses the external pdftotext process.
use crate::database::Result;
use quick_xml::{events::Event, name::ResolveResult, NsReader};
use serde_json::{json, Value};
use std::fs::File;
use std::io::{Cursor, ErrorKind, Read};
use std::path::Path;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};
use zip::ZipArchive;

const MAX_CHARS: usize = 120_000;
const NS: &[u8] = b"http://schemas.openxmlformats.org/wordprocessingml/2006/main";
pub(crate) const MAX_UPLOAD: usize = 8 * 1024 * 1024;
const WORD_NOTE: &str = "提取 Word 正文、表格文字及页眉页脚；不执行宏，不读取外部链接。";
const PDF_NOTE: &str = "提取 PDF 前 60 页的文字层。";

fn central_count(data: &[u8], start: usize) -> Result<usize> {
    // zip indexes by name. Count central-directory entries before using that index,
    // otherwise a later entry can silently replace an earlier duplicate.
    let mut pos = start;
    let mut count = 0;
    while data.get(pos..pos + 4) == Some(b"PK\x01\x02") {
        let header = data.get(pos..pos + 46).ok_or("Word 压缩目录损坏")?;
        let lengths = |i| u16::from_le_bytes([header[i], header[i + 1]]) as usize;
        pos += 46 + lengths(28) + lengths(30) + lengths(32);
        count += 1;
        if count > 512 || pos > data.len() {
            return Err("Word 压缩包异常、加密或包含宏".into());
        }
    }
    Ok(count)
}

fn paragraphs(xml: &[u8], out: &mut Vec<String>, chars: &mut usize) -> Result<bool> {
    let mut reader = NsReader::from_reader(xml);
    reader.config_mut().expand_empty_elements = true;
    let mut text = String::new();
    let mut ranges = Vec::new();
    let mut active = Vec::new();
    let mut depth = 0usize;
    let mut saw_root = false;
    let mut in_text = false;
    loop {
        let (namespace, event) = reader.read_resolved_event()?;
        let word = matches!(namespace, ResolveResult::Bound(n) if n.as_ref() == NS);
        match event {
            Event::Eof => {
                if depth != 0 || !saw_root {
                    return Err("Word XML 文档不完整".into());
                }
                break;
            }
            Event::DocType(_) => return Err("Word 不允许 XML 外部实体".into()),
            Event::Start(e) => {
                if depth == 0 && saw_root {
                    return Err("Word XML 文档包含多个根节点".into());
                }
                saw_root = true;
                depth += 1;
                if word {
                    match e.local_name().as_ref() {
                        b"p" => {
                            active.push(ranges.len());
                            ranges.push(text.len()..text.len());
                        }
                        b"t" => in_text = true,
                        b"tab" if !active.is_empty() => text.push('\t'),
                        b"br" if !active.is_empty() => text.push('\n'),
                        _ => {}
                    }
                }
            }
            Event::End(e) => {
                depth = depth.checked_sub(1).ok_or("Word XML 文档损坏")?;
                if word {
                    match e.local_name().as_ref() {
                        b"t" => in_text = false,
                        b"p" => {
                            let index = active.pop().ok_or("Word XML 段落损坏")?;
                            ranges[index].end = text.len();
                        }
                        _ => {}
                    }
                }
            }
            Event::Text(e) if depth == 0 && !e.as_ref().iter().all(u8::is_ascii_whitespace) => {
                return Err("Word XML 文档根节点外含有正文".into());
            }
            Event::Text(e) if in_text && !active.is_empty() => text.push_str(&e.xml10_content()?),
            Event::CData(e) if in_text && !active.is_empty() => text.push_str(&e.decode()?),
            Event::GeneralRef(e) if in_text && !active.is_empty() => {
                text.push_str(&quick_xml::escape::unescape(&format!("&{};", e.decode()?))?);
            }
            _ => {}
        }
    }
    // Word textboxes may nest paragraphs. Match ElementTree preorder while storing
    // their overlapping text just once during parsing.
    for range in ranges {
        let paragraph = &text[range];
        *chars += paragraph.chars().count() + 1;
        out.push(paragraph.to_owned());
        if *chars > MAX_CHARS {
            return Ok(true);
        }
    }
    Ok(false)
}

pub fn docx_text(data: &[u8]) -> Result<(String, bool)> {
    if data.len() > MAX_UPLOAD {
        return Err("Word 压缩包超过上限".into());
    }
    let mut archive = ZipArchive::new(Cursor::new(data))?;
    if central_count(data, archive.central_directory_start() as usize)? != archive.len() {
        return Err("Word 压缩包包含重复项".into());
    }
    let mut size = 0u64;
    let mut parts = Vec::new();
    let mut has_types = false;
    for i in 0..archive.len() {
        let entry = archive.by_index_raw(i)?;
        let name = entry.name();
        size = size.saturating_add(entry.size());
        if size > 32 * 1024 * 1024
            || entry.encrypted()
            || name.starts_with(['/', '\\'])
            || name.split(['/', '\\']).any(|segment| segment == "..")
            || name.contains('\0')
            || name.to_ascii_lowercase().ends_with("vbaproject.bin")
        {
            return Err("Word 压缩包异常、加密或包含宏".into());
        }
        has_types |= name == "[Content_Types].xml";
        if (name.starts_with("word/header") || name.starts_with("word/footer"))
            && name.ends_with(".xml")
        {
            parts.push(name.to_owned());
        }
    }
    if !has_types {
        return Err("不是有效的 DOCX 文档".into());
    }
    parts.sort();
    let mut output = Vec::new();
    let mut chars = 0;
    for name in std::iter::once("word/document.xml").chain(parts.iter().map(String::as_str)) {
        let file = archive.by_name(name)?;
        const XML_LIMIT: u64 = 4 * 1024 * 1024;
        if file.size() > XML_LIMIT {
            return Err("Word 正文超过解析上限".into());
        }
        let mut xml = Vec::new();
        file.take(XML_LIMIT + 1).read_to_end(&mut xml)?;
        if xml.len() as u64 > XML_LIMIT {
            return Err("Word 正文超过解析上限".into());
        }
        if [b"<!DOCTYPE".as_slice(), b"<!ENTITY"]
            .iter()
            .any(|s| xml.windows(s.len()).any(|w| w.eq_ignore_ascii_case(s)))
        {
            return Err("Word 不允许 XML 外部实体".into());
        }
        if paragraphs(&xml, &mut output, &mut chars)? {
            return Ok((output.join("\n"), true));
        }
    }
    Ok((output.join("\n"), false))
}

pub fn document_result(text: &str, truncated: bool, pdf: bool) -> Result<Value> {
    let clean = text.replace('\0', "");
    let clean = clean.trim();
    if clean.is_empty() {
        return Err("没有提取到文字".into());
    }
    let mut chars = clean.chars();
    let text: String = chars.by_ref().take(MAX_CHARS).collect();
    let truncated = truncated || chars.next().is_some();
    let mut note = if pdf { PDF_NOTE } else { WORD_NOTE }.to_owned();
    if truncated {
        note.push_str(" 正文已截断至 120000 字符。");
    }
    Ok(json!({"text":text,"truncated":truncated,"note":note}))
}

/// Return None only when pdftotext is missing. A failed parser must not restart
/// the same work in a second process with a fresh timeout.
pub fn pdf_text(path: &Path) -> Result<Option<String>> {
    let mut file = File::open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.len() > MAX_UPLOAD as u64 {
        return Err("PDF 文件超过8MiB或文件类型无效".into());
    }
    let mut magic = [0; 5];
    if file.read_exact(&mut magic).is_err() || &magic != b"%PDF-" {
        return Err("PDF 文件头无效".into());
    }
    let tmp = tempfile::tempdir()?;
    let output = tmp.path().join("text");
    let mut command = Command::new("pdftotext");
    command.env_clear();
    for name in [
        "PATH",
        "SystemRoot",
        "WINDIR",
        "TMP",
        "TEMP",
        "TMPDIR",
        "LANG",
    ] {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    let child = command
        .args(["-f", "1", "-l", "60", "-enc", "UTF-8", "-layout"])
        .arg(path)
        .arg(&output)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn();
    let mut child = match child {
        Ok(child) => child,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let status = match child.try_wait() {
            Ok(status) => status,
            Err(err) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(err.into());
            }
        };
        if let Some(status) = status {
            if !status.success() || !output.exists() {
                return Err("PDF 损坏、已加密或无法解析".into());
            }
            let mut bytes = Vec::new();
            File::open(&output)?
                .take((4 * (MAX_CHARS + 1)) as u64)
                .read_to_end(&mut bytes)?;
            return Ok(Some(String::from_utf8_lossy(&bytes).into_owned()));
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            child.wait()?;
            return Err("PDF 解析超过10秒上限".into());
        }
        thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use zip::{write::SimpleFileOptions, CompressionMethod, ZipWriter};

    #[test]
    fn deflated_word_text_preserves_namespaces_entities_and_tabs() -> Result<()> {
        let mut doc = ZipWriter::new(Cursor::new(Vec::new()));
        let options = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
        doc.start_file("[Content_Types].xml", options)?;
        doc.write_all(b"<Types/>")?;
        doc.start_file("word/document.xml", options)?;
        doc.write_all("<d xmlns:x='http://schemas.openxmlformats.org/wordprocessingml/2006/main'><x:p><x:t>甲&amp;乙</x:t><x:tab/><x:t>&#x1F642;</x:t><x:br/><t>ignored</t></x:p></d>".as_bytes())?;
        doc.start_file("word/header1.xml", options)?;
        doc.write_all("<p xmlns='http://schemas.openxmlformats.org/wordprocessingml/2006/main'><t>页眉</t></p>".as_bytes())?;
        let data = doc.finish()?.into_inner();
        assert_eq!(docx_text(&data)?, ("甲&乙\t🙂\n\n页眉".into(), false));
        Ok(())
    }
}
