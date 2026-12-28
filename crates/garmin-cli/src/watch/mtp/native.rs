//! libmtp ABI 9, checked against https://github.com/libmtp/libmtp/blob/v1.1.22/src/libmtp.h.in
//! Only LP64 macOS and Linux are enabled (in particular, time_t is 64 bits).
use super::{error, identify, Device, Entry, Writable, MAX_OBJECTS, NO_DEVICE, ROOT};
use crate::Result;
use libloading::Library;
use std::collections::BTreeMap;
use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::ptr;
use std::sync::{Mutex, OnceLock};

const GARMIN_VID: u16 = 0x091e;
const NO_DEVICE_ATTACHED: c_int = 5;
const FILETYPE_FOLDER: c_int = 0;
const FILETYPE_UNKNOWN: c_int = 44; // LIBMTP_FILETYPE_UNKNOWN, ABI 9

unsafe extern "C" {
    fn strdup(name: *const c_char) -> *mut c_char;
}

#[cfg(target_os = "macos")]
const LIBRARIES: &[&str] = &[
    "/opt/homebrew/opt/libmtp/lib/libmtp.9.dylib",
    "/usr/local/opt/libmtp/lib/libmtp.9.dylib",
    "/opt/homebrew/lib/libmtp.9.dylib",
    "/usr/local/lib/libmtp.9.dylib",
];
#[cfg(target_os = "linux")]
const LIBRARIES: &[&str] = &["libmtp.so.9"];

#[repr(C)]
struct DeviceEntry {
    vendor: *mut c_char,
    vendor_id: u16,
    product: *mut c_char,
    product_id: u16,
    flags: u32,
}

#[repr(C)]
struct RawDevice {
    entry: DeviceEntry,
    bus: u32,
    number: u8,
}

// Only access the public prefixes of these library-owned structs by pointer.
#[repr(C)]
struct MtpDevice {
    object_bitsize: u8,
    params: *mut c_void,
    usb_info: *mut c_void,
    storage: *mut Storage,
}

#[repr(C)]
struct Storage {
    id: u32,
    storage_type: u16,
    filesystem_type: u16,
    access: u16,
    capacity: u64,
    free_bytes: u64,
    free_objects: u64,
    description: *mut c_char,
    volume: *mut c_char,
    next: *mut Storage,
}

#[repr(C)]
struct File {
    id: u32,
    parent: u32,
    storage: u32,
    name: *mut c_char,
    size: u64,
    modified: i64,
    kind: c_int,
}

type Put = unsafe extern "C" fn(*mut c_void, *mut c_void, u32, *mut u8, *mut u32) -> u16;
type Get = unsafe extern "C" fn(*mut c_void, *mut c_void, u32, *mut u8, *mut u32) -> u16;
type SendFile = unsafe extern "C" fn(
    *mut MtpDevice,
    Get,
    *mut c_void,
    *mut File,
    Option<Progress>,
    *const c_void,
) -> c_int;
type Progress = unsafe extern "C" fn(u64, u64, *const c_void) -> c_int;

struct Api {
    library: Library,
    detect: unsafe extern "C" fn(*mut *mut RawDevice, *mut c_int) -> c_int,
    open: unsafe extern "C" fn(*mut RawDevice) -> *mut MtpDevice,
    release: unsafe extern "C" fn(*mut MtpDevice),
    serial: unsafe extern "C" fn(*mut MtpDevice) -> *mut c_char,
    errors: unsafe extern "C" fn(*mut MtpDevice) -> *mut c_void,
    clear: unsafe extern "C" fn(*mut MtpDevice),
    children: unsafe extern "C" fn(*mut MtpDevice, u32, u32, *mut *mut u32) -> c_int,
    metadata: unsafe extern "C" fn(*mut MtpDevice, u32) -> *mut File,
    destroy: unsafe extern "C" fn(*mut File),
    download: unsafe extern "C" fn(
        *mut MtpDevice,
        u32,
        Put,
        *mut c_void,
        Option<Progress>,
        *const c_void,
    ) -> c_int,
    free: unsafe extern "C" fn(*mut c_void),
}

impl Api {
    fn load(paths: &[&str]) -> Option<Self> {
        // SAFETY: load only known ABI 9 libraries. Symbol types above follow
        // libmtp.h. The library stays loaded for the lifetime of every pointer.
        paths.iter().find_map(|path| unsafe {
            let library = Library::new(path).ok()?;
            let init = *library.get::<unsafe extern "C" fn()>(b"LIBMTP_Init").ok()?;
            let api = Self {
                detect: *library.get(b"LIBMTP_Detect_Raw_Devices").ok()?,
                open: *library.get(b"LIBMTP_Open_Raw_Device_Uncached").ok()?,
                release: *library.get(b"LIBMTP_Release_Device").ok()?,
                serial: *library.get(b"LIBMTP_Get_Serialnumber").ok()?,
                errors: *library.get(b"LIBMTP_Get_Errorstack").ok()?,
                clear: *library.get(b"LIBMTP_Clear_Errorstack").ok()?,
                children: *library.get(b"LIBMTP_Get_Children").ok()?,
                metadata: *library.get(b"LIBMTP_Get_Filemetadata").ok()?,
                destroy: *library.get(b"LIBMTP_destroy_file_t").ok()?,
                download: *library.get(b"LIBMTP_Get_File_To_Handler").ok()?,
                free: *library.get(b"LIBMTP_FreeMemory").ok()?,
                library,
            };
            init();
            Some(api)
        })
    }

    fn discover(&self) -> Result<Vec<(String, Session<'_>)>> {
        let mut raw = ptr::null_mut();
        let mut count = 0;
        // SAFETY: detect returns an owned array of count raw descriptors.
        let status = unsafe { (self.detect)(&mut raw, &mut count) };
        if status == NO_DEVICE_ATTACHED || (status == 0 && count == 0) {
            return Err(error(NO_DEVICE));
        }
        if status != 0 || count < 0 || raw.is_null() {
            return Err(error(
                "MTP detection failed. Close other MTP clients and check USB permissions.",
            ));
        }
        // SAFETY: each descriptor is valid through open, which copies it.
        // Collect the result before freeing the array, including on failure.
        unsafe {
            let devices = std::slice::from_raw_parts_mut(raw, count as usize)
                .iter_mut()
                .filter(|descriptor| descriptor.entry.vendor_id == GARMIN_VID)
                .map(|descriptor| {
                    let handle = (self.open)(descriptor);
                    if handle.is_null() {
                        return Err(error("Cannot open Garmin MTP device. Close Garmin Express and other MTP clients, check USB permissions and reconnect."));
                    }
                    let device = Session { api: self, handle, connection:(descriptor.bus,descriptor.number,descriptor.entry.product_id) };
                    // Open may leave unrelated battery-level warnings. Storage
                    // failures leave a null list, checked separately on scan.
                    (self.clear)(handle);
                    Ok((device.serial()?, device))
                })
                .collect();
            (self.free)(raw.cast());
            devices
        }
    }
}

// libmtp requires one initialization per process. Serialize sessions and
// enumerate again on every call, even when discovery just ran.
pub(super) fn with_devices<T>(
    run: impl FnOnce(BTreeMap<String, Session<'_>>) -> Result<T>,
) -> Result<T> {
    static API: OnceLock<Option<Api>> = OnceLock::new();
    static LOCK: Mutex<()> = Mutex::new(());
    let _guard = LOCK
        .lock()
        .map_err(|_| error("MTP session interrupted. Restart the CLI."))?;
    let api = API.get_or_init(|| Api::load(LIBRARIES)).as_ref().ok_or_else(|| {
        error("Garmin USB access requires libmtp 1.1.21 or newer (ABI 9). Check Homebrew libmtp on macOS or libmtp.so.9 on Linux.")
    })?;
    run(identify(api.discover()?)?)
}

// SAFETY: caller supplies a null or live, NUL-terminated library string.
unsafe fn copy_string(value: *const c_char) -> Result<String> {
    if value.is_null() {
        return Err(error(
            "Garmin MTP returned a missing serial or object name.",
        ));
    }
    unsafe { CStr::from_ptr(value) }
        .to_str()
        .map(str::to_owned)
        .map_err(|_| error("Garmin MTP returned invalid UTF-8."))
}

pub(super) struct Session<'a> {
    connection: super::Connection,
    api: &'a Api,
    handle: *mut MtpDevice,
}

impl Drop for Session<'_> {
    fn drop(&mut self) {
        // SAFETY: each successful open is owned by exactly one Session.
        unsafe { (self.api.release)(self.handle) }
    }
}

impl Session<'_> {
    fn serial(&self) -> Result<String> {
        // SAFETY: libmtp returns an owned string or null. Copy before freeing.
        unsafe {
            let serial = (self.api.serial)(self.handle);
            let name = copy_string(serial);
            (self.api.free)(serial.cast());
            self.check()?;
            name
        }
    }

    fn check(&self) -> Result<()> {
        // SAFETY: the error stack is borrowed from this live device.
        if !unsafe { (self.api.errors)(self.handle) }.is_null() {
            return Err(error(
                "Garmin MTP reported an incomplete read. Reconnect and retry.",
            ));
        }
        Ok(())
    }

    fn entry(&self, storage: u32, parent: u32, id: u32) -> Result<Entry> {
        if matches!(id, 0 | ROOT) {
            return Err(error("Garmin MTP returned a reserved object ID."));
        }
        // SAFETY: metadata returns a single owned file. Copy the name before
        // destroying it, even when the name or parent cannot be validated.
        unsafe {
            let file = (self.api.metadata)(self.handle, id);
            if file.is_null() {
                return Err(error("Garmin MTP could not read object metadata."));
            }
            let valid = (*file).id == id
                && (*file).storage == storage
                && ((*file).parent == parent || (parent == ROOT && (*file).parent == 0));
            let name = copy_string((*file).name);
            let folder = (*file).kind == FILETYPE_FOLDER;
            let size = (*file).size;
            (self.api.destroy)(file);
            self.check()?;
            if !valid {
                return Err(error(
                    "Garmin MTP returned an object outside its expected directory.",
                ));
            }
            Ok(Entry {
                id,
                name: name?,
                folder,
                size,
            })
        }
    }
}

impl Device for Session<'_> {
    fn storage(&self) -> Result<u32> {
        // SAFETY: uncached open populates the device-owned storage list.
        // No other library call can replace it while we examine its head.
        unsafe {
            let storage = (*self.handle).storage;
            if storage.is_null() || matches!((*storage).id, 0 | ROOT) {
                return Err(error(
                    "No readable Garmin MTP storage. Check MTP mode and firmware.",
                ));
            }
            if !(*storage).next.is_null() {
                return Err(error("Multiple Garmin MTP storage volumes. Cannot identify a unique workout storage."));
            }
            Ok((*storage).id)
        }
    }

    fn children(&self, storage: u32, parent: u32) -> Result<Vec<Entry>> {
        // Get_Files_And_Folders silently skips failures in Get_Filemetadata.
        // Use the counted IDs instead, and require metadata for every one.
        let mut ids = ptr::null_mut();
        // SAFETY: Get_Children transfers a heap array only for positive counts.
        let count = unsafe { (self.api.children)(self.handle, storage, parent, &mut ids) };
        if count < 0 || (count > 0 && ids.is_null()) {
            return Err(error(
                "Cannot enumerate Garmin MTP folder. Check the connection and firmware.",
            ));
        }
        if count == 0 {
            self.check()?;
            return Ok(Vec::new());
        }
        // SAFETY: copy exactly count IDs, then free the original array once.
        let handles = unsafe {
            let handles = (count as usize <= MAX_OBJECTS)
                .then(|| std::slice::from_raw_parts(ids, count as usize).to_vec());
            (self.api.free)(ids.cast());
            handles.ok_or_else(|| error("Too many objects in Garmin MTP folder."))?
        };
        self.check()?;
        handles
            .into_iter()
            .map(|id| self.entry(storage, parent, id))
            .collect()
    }

    fn read(&self, id: u32, size: usize) -> Result<Vec<u8>> {
        let mut transfer = Transfer {
            data: Vec::with_capacity(size),
            remaining: size,
        };
        // SAFETY: Get_File_To_Handler invokes put synchronously with a pointer
        // to this exclusive, bounded transfer. It retains no callback context.
        let status = unsafe {
            (self.api.download)(
                self.handle,
                id,
                put,
                ptr::from_mut(&mut transfer).cast(),
                None,
                ptr::null(),
            )
        };
        if status != 0 || transfer.remaining != 0 {
            return Err(error(
                "Incomplete Garmin workout transfer. Reconnect and retry.",
            ));
        }
        self.check()?;
        Ok(transfer.data)
    }
}

impl Writable for Session<'_> {
    fn connection(&self) -> super::Connection {
        self.connection
    }
    fn refresh(&self) -> Result<(String, u32)> {
        let serial = self.serial()?;
        // SAFETY: Get_Storage refreshes the session-owned list. No pointer
        // into the old list is retained. 0 is LIBMTP_STORAGE_SORTBY_NOTSORTED.
        unsafe {
            let refresh = self
                .api
                .library
                .get::<unsafe extern "C" fn(*mut MtpDevice, c_int) -> c_int>(b"LIBMTP_Get_Storage")
                .map_err(|_| error("libmtp cannot refresh storage."))?;
            if refresh(self.handle, 0) != 0 {
                return Err(error("Cannot refresh Garmin MTP storage."));
            }
        }
        self.check()?;
        let storage = self.storage()?;
        super::unit::check(self, storage, &serial)?;
        Ok((serial, storage))
    }

    fn upload(&mut self, storage: u32, parent: u32, name: &str, data: &[u8]) -> Result<()> {
        let name = CString::new(name).map_err(|_| error("Invalid MTP filename."))?;
        let mut remaining = data;
        // SAFETY: use ABI 9 symbols only for this upload. The C file owns a
        // strdup allocation (libmtp can replace/free it). Send consumes the
        // callback context synchronously. destroy releases the file and name.
        unsafe {
            let library = &self.api.library;
            let new_file = library
                .get::<unsafe extern "C" fn() -> *mut File>(b"LIBMTP_new_file_t")
                .map_err(|_| error("libmtp cannot allocate upload metadata."))?;
            let send = library
                .get::<SendFile>(b"LIBMTP_Send_File_From_Handler")
                .map_err(|_| error("libmtp does not support uploads."))?;
            let file = new_file();
            if file.is_null() {
                return Err(error("Cannot allocate MTP upload metadata."));
            }
            (*file).name = strdup(name.as_ptr());
            if (*file).name.is_null() {
                (self.api.destroy)(file);
                return Err(error("Cannot allocate MTP filename."));
            }
            (*file).storage = storage;
            (*file).parent = parent;
            (*file).size = data.len() as u64;
            (*file).kind = FILETYPE_UNKNOWN;
            let status = send(
                self.handle,
                get,
                ptr::from_mut(&mut remaining).cast(),
                file,
                None,
                ptr::null(),
            );
            let valid = !matches!((*file).id, 0 | ROOT)
                && (*file).storage == storage
                && (*file).parent == parent;
            (self.api.destroy)(file);
            if status != 0 || !valid || !remaining.is_empty() || self.check().is_err() {
                return Err(error(
                    "MTP upload unconfirmed. Inspect GARMIN/NewFiles before any further changes.",
                ));
            }
        }
        Ok(())
    }

    fn delete(&mut self, id: u32) -> Result<()> {
        if matches!(id, 0 | ROOT) {
            return Err(error("Refusing reserved Garmin MTP object ID."));
        }
        // SAFETY: ABI 9 takes a single object handle on this live session.
        unsafe {
            let delete = self
                .api
                .library
                .get::<unsafe extern "C" fn(*mut MtpDevice, u32) -> c_int>(b"LIBMTP_Delete_Object")
                .map_err(|_| error("libmtp does not support removal."))?;
            if delete(self.handle, id) != 0 || self.check().is_err() {
                return Err(error(
                    "MTP removal unconfirmed. Inspect the watch before any further changes.",
                ));
            }
        }
        Ok(())
    }
}

unsafe extern "C" fn get(
    _: *mut c_void,
    context: *mut c_void,
    want: u32,
    dest: *mut u8,
    got: *mut u32,
) -> u16 {
    // SAFETY: libmtp supplies the original exclusive slice cursor, writable
    // count and a distinct output buffer of want bytes. A short read ends it.
    unsafe {
        let remaining = &mut *context.cast::<&[u8]>();
        *got = 0;
        let count = remaining.len().min(want as usize);
        if count > 0 {
            if dest.is_null() {
                return 1;
            }
            ptr::copy_nonoverlapping(remaining.as_ptr(), dest, count);
            *remaining = &remaining[count..];
            *got = count as u32;
        }
        0
    }
}

struct Transfer {
    data: Vec<u8>,
    remaining: usize,
}

unsafe extern "C" fn put(
    _: *mut c_void,
    context: *mut c_void,
    len: u32,
    bytes: *mut u8,
    written: *mut u32,
) -> u16 {
    // SAFETY: libmtp supplies the original context and writable count. The
    // input is valid for len bytes. Never grow the preallocated buffer.
    unsafe {
        let transfer = &mut *context.cast::<Transfer>();
        *written = 0;
        if len as usize > transfer.remaining || (len != 0 && bytes.is_null()) {
            return 1; // LIBMTP_HANDLER_RETURN_ERROR
        }
        if len != 0 {
            transfer
                .data
                .extend_from_slice(std::slice::from_raw_parts(bytes, len as usize));
            transfer.remaining -= len as usize;
        }
        *written = len;
        0 // LIBMTP_HANDLER_RETURN_OK
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::mem::{offset_of, size_of};

    #[test]
    fn unavailable_runtime_needs_no_usb_access() {
        assert!(Api::load(&["/dev/null/libmtp"]).is_none());
    }

    #[test]
    fn matches_libmtp_lp64_header() {
        assert_eq!(size_of::<RawDevice>(), 40);
        assert_eq!(offset_of!(DeviceEntry, vendor_id), 8);
        assert_eq!(offset_of!(MtpDevice, storage), 24);
        assert_eq!(offset_of!(Storage, next), 56);
        assert_eq!(offset_of!(File, parent), 4);
        assert_eq!(offset_of!(File, storage), 8);
        assert_eq!(offset_of!(File, name), 16);
        assert_eq!(offset_of!(File, size), 24);
        assert_eq!(offset_of!(File, kind), 40);
    }

    #[test]
    fn upload_callback_caps_chunks_and_reports_eof() {
        let mut remaining: &[u8] = &[0, 255, 7];
        let mut take = |dest: &mut [u8]| {
            let mut count = u32::MAX;
            let status = unsafe {
                get(
                    ptr::null_mut(),
                    ptr::from_mut(&mut remaining).cast(),
                    dest.len() as u32,
                    dest.as_mut_ptr(),
                    &mut count,
                )
            };
            assert_eq!(status, 0);
            count
        };
        let mut dest = [42; 2];
        assert_eq!(take(&mut []), 0);
        assert_eq!(take(&mut dest), 2);
        assert_eq!(dest, [0, 255]);
        assert_eq!(take(&mut dest), 1);
        assert_eq!(dest, [7, 255]);
        assert_eq!(take(&mut dest), 0);
        assert!(remaining.is_empty());
    }

    #[test]
    fn callback_preserves_chunks_and_rejects_excess_data() {
        let mut transfer = Transfer {
            data: Vec::with_capacity(3),
            remaining: 3,
        };
        let mut feed = |chunk: &mut [u8]| {
            let mut written = u32::MAX;
            let status = unsafe {
                put(
                    ptr::null_mut(),
                    ptr::from_mut(&mut transfer).cast(),
                    chunk.len() as u32,
                    chunk.as_mut_ptr(),
                    &mut written,
                )
            };
            (status, written)
        };
        assert_eq!(feed(&mut [0xff]), (0, 1));
        assert_eq!(feed(&mut [0, 42]), (0, 2));
        assert_eq!(feed(&mut [7]), (1, 0));
        assert_eq!(transfer.data, vec![0xff, 0, 42]);
    }
}
