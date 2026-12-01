use std::ffi::{CStr, c_char};
#[cfg(unix)]
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::{ptr, slice};

use xet::xet_session::{
    XetDownloadStreamGroup, XetFileDownloadGroup, XetFileInfo, XetSessionBuilder,
};

struct Client {
    streams: XetDownloadStreamGroup,
    files: XetFileDownloadGroup,
}

type Error = Box<dyn std::error::Error>;

fn open(endpoint: &str) -> Result<Client, Error> {
    let session = XetSessionBuilder::new().build()?;
    let streams = session
        .new_download_stream_group()?
        .with_endpoint(endpoint)
        .with_token_info("fixture", 4102444800)
        .build_blocking()?;
    let files = session
        .new_file_download_group()?
        .with_endpoint(endpoint)
        .with_token_info("fixture", 4102444800)
        .build_blocking()?;
    Ok(Client { streams, files })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn checkpoint_open(endpoint: *const c_char) -> *mut Client {
    let endpoint = unsafe { CStr::from_ptr(endpoint) }.to_str().unwrap_or("");
    match open(endpoint) {
        Ok(client) => Box::into_raw(Box::new(client)),
        Err(err) => {
            eprintln!("{err}");
            ptr::null_mut()
        }
    }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn checkpoint_close(client: *mut Client) {
    let client = unsafe { Box::from_raw(client) };
    let _ = client.streams.finish_blocking();
    let _ = client.files.finish_blocking();
}

fn status(result: Result<(), Error>) -> *const c_char {
    match result {
        Ok(()) => ptr::null(),
        Err(err) => {
            eprintln!("{err}");
            c"xet-core transfer failed".as_ptr()
        }
    }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn checkpoint_read(
    client: &Client,
    hash: *const c_char,
    size: u64,
    start: u64,
    dest: *mut u8,
    len: usize,
) -> *const c_char {
    status((|| {
        let info = XetFileInfo::new(unsafe { CStr::from_ptr(hash) }.to_str()?.to_owned(), size);
        let end = start
            .checked_add(len as u64)
            .filter(|end| *end <= size)
            .ok_or("invalid range")?;
        if len == 0 {
            return Ok(());
        }
        let range = (len as u64 != size).then_some(start..end);
        let mut stream = client.streams.download_stream_blocking(info, range)?;
        let mut dest = unsafe { slice::from_raw_parts_mut(dest, len) };
        while let Some(bytes) = stream.blocking_next()? {
            let (out, rest) = dest
                .split_at_mut_checked(bytes.len())
                .ok_or("long stream")?;
            out.copy_from_slice(&bytes);
            dest = rest;
        }
        if !dest.is_empty() {
            return Err("short stream".into());
        }
        Ok(())
    })())
}

#[unsafe(no_mangle)]
unsafe extern "C" fn checkpoint_save(
    client: &Client,
    hash: *const c_char,
    size: u64,
    path: *const c_char,
) -> *const c_char {
    status((|| {
        let info = XetFileInfo::new(unsafe { CStr::from_ptr(hash) }.to_str()?.to_owned(), size);
        let path = unsafe { CStr::from_ptr(path) };
        #[cfg(unix)]
        let path = std::ffi::OsStr::from_bytes(path.to_bytes());
        #[cfg(windows)]
        let path = path.to_str()?;
        client
            .files
            .download_file_to_path_blocking(info, Path::new(path).to_owned())?
            .finish_blocking()?;
        Ok(())
    })())
}
