//! A function's code as Lambda takes it: a zip file, unpacked under the task root.

use std::fs::{self, File, Permissions};
use std::io::{self, Cursor};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use zip::ZipArchive;

/// The most a function's code may be once it is unpacked, as Lambda has it: 250 MB.
const MOST: u64 = 250 * 1024 * 1024;

pub fn unpack(zip: Vec<u8>, root: &Path) -> io::Result<u32> {
    let mut archive = ZipArchive::new(Cursor::new(zip))?;
    let (mut files, mut left) = (0, MOST);
    for at in 0..archive.len() {
        let mut entry = archive.by_index(at)?;
        // A name that is absolute or climbs out of the root is no name of the function's code.
        let Some(name) = entry.enclosed_name() else {
            return Err(io::Error::other(format!("{:?} is outside it", entry.name())));
        };
        let place = root.join(name);
        if entry.is_dir() {
            fs::create_dir_all(&place)?;
            continue;
        }
        if entry.is_symlink() {
            return Err(io::Error::other(format!("{:?} is a link", entry.name())));
        }
        if let Some(parent) = place.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut file = File::create(&place)?;
        let wrote = io::copy(&mut io::Read::take(&mut entry, left + 1), &mut file)?;
        left =
            left.checked_sub(wrote).ok_or_else(|| io::Error::other("it unpacks to over 250 MB"))?;
        // Zip files made on Windows carry no mode: such a file can be read and run, as Lambda has it.
        let mode = entry.unix_mode().map_or(0o755, |mode| (mode & 0o777) | 0o444);
        file.set_permissions(Permissions::from_mode(mode))?;
        files += 1;
    }
    // A point holds what the disk does not have yet, in the machine's memory. The function's next version may be made from
    // this disk alone.
    rustix::fs::syncfs(File::open(root)?)?;
    Ok(files)
}
