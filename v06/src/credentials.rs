use anyhow::{bail, ensure, Context, Result};
use std::{env, fs, io::Read, os::unix::fs::MetadataExt, path::Path};

pub fn load() -> Result<(String, String)> {
    match (env::var_os("MEXC_API_KEY"), env::var_os("MEXC_API_SECRET")) {
        (None, None) => read_file(Path::new(".env")),
        (Some(key), Some(secret)) => validate(
            key.to_str().context("Invalid API key encoding")?,
            secret.to_str().context("Invalid API secret encoding")?,
        ),
        _ => bail!(
            "Incomplete MEXC environment. Run unset MEXC_API_KEY MEXC_API_SECRET to use v06/.env"
        ),
    }
}

fn read_file(path: &Path) -> Result<(String, String)> {
    let original =
        fs::symlink_metadata(path).context("Run bash setup-env.sh from v06 to create .env")?;
    ensure!(
        original.is_file(),
        "Use a regular .env file without symlinks"
    );
    let file = fs::File::open(path).context("Cannot open v06/.env")?;
    let meta = file.metadata()?;
    ensure!(
        meta.dev() == original.dev()
            && meta.ino() == original.ino()
            && meta.uid() == fs::metadata("/proc/self")?.uid(),
        "Check .env owner and file identity"
    );
    ensure!(
        meta.mode() & 0o077 == 0,
        "Restrict .env permissions with chmod 600 .env"
    );
    let mut contents = String::new();
    file.take(8193)
        .read_to_string(&mut contents)
        .context("Use UTF-8 for .env")?;
    ensure!(contents.len() <= 8192, "Oversized .env file");
    parse(&contents)
}

fn parse(contents: &str) -> Result<(String, String)> {
    let mut key = None;
    let mut secret = None;
    for (index, line) in contents.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (name, value) = line
            .split_once('=')
            .with_context(|| format!("Expected NAME=value in .env line {}", index + 1))?;
        let field = match name.trim() {
            "MEXC_API_KEY" => &mut key,
            "MEXC_API_SECRET" => &mut secret,
            _ => bail!(
                "Only MEXC_API_KEY and MEXC_API_SECRET allowed in .env (line {})",
                index + 1
            ),
        };
        let value = value.trim();
        let value = match value.chars().next() {
            Some(q @ ('"' | '\'')) => value[1..]
                .strip_suffix(q)
                .context("Unclosed quote in .env")?,
            _ => value,
        };
        ensure!(
            field.replace(value).is_none(),
            "Duplicate .env field on line {}",
            index + 1
        );
    }
    validate(
        key.context("Missing MEXC_API_KEY in .env")?,
        secret.context("Missing MEXC_API_SECRET in .env")?,
    )
}

fn validate(key: &str, secret: &str) -> Result<(String, String)> {
    for value in [key, secret] {
        ensure!(
            (1..=512).contains(&value.len()) && value.bytes().all(|c| c.is_ascii_graphic()),
            "Check both MEXC credentials for empty values or spaces"
        );
    }
    Ok((key.into(), secret.into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn credentials_are_literal_and_errors_redacted() {
        let pair = parse("MEXC_API_KEY='sample'\r\nMEXC_API_SECRET=abc$DEF=#\r\n").unwrap();
        assert_eq!(pair, ("sample".into(), "abc$DEF=#".into()));
        for extra in [
            "MEXC_LIVE_ACK=I_ACCEPT_REAL_LOSS",
            "MEXC_API_KEY=sample",
            "sample",
        ] {
            let error = parse(&format!(
                "MEXC_API_KEY=sample\nMEXC_API_SECRET=private\n{extra}"
            ))
            .unwrap_err()
            .to_string();
            assert!(!error.contains("sample") && !error.contains("private"));
        }
        assert!(parse(include_str!("../.env.example")).is_err());
    }
}
