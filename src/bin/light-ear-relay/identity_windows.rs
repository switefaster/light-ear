//! Private ACL at creation, before the first byte is written. Verify it on
//! the open handle as files restored from backups may inherit permissions.
use std::{
    fs::{File, Metadata},
    io,
    os::windows::{
        ffi::OsStrExt,
        fs::MetadataExt,
        io::{AsRawHandle, FromRawHandle},
    },
    path::Path,
    ptr::null_mut,
};
use windows_sys::Win32::{
    Foundation::{GENERIC_READ, GENERIC_WRITE, INVALID_HANDLE_VALUE, LocalFree},
    Security::{
        ACCESS_ALLOWED_ACE, ACE_HEADER,
        Authorization::{
            ConvertStringSecurityDescriptorToSecurityDescriptorW, GetSecurityInfo, SDDL_REVISION_1,
            SE_FILE_OBJECT,
        },
        DACL_SECURITY_INFORMATION, EqualSid, GetAce, IsWellKnownSid, OWNER_SECURITY_INFORMATION,
        PSECURITY_DESCRIPTOR, SECURITY_ATTRIBUTES, WinBuiltinAdministratorsSid,
        WinCreatorOwnerRightsSid, WinLocalSystemSid,
    },
    Storage::FileSystem::{
        CREATE_NEW, CreateFileW, FILE_ATTRIBUTE_NORMAL, FILE_ATTRIBUTE_REPARSE_POINT,
        FILE_SHARE_DELETE, FILE_SHARE_READ,
    },
    System::SystemServices::ACCESS_ALLOWED_ACE_TYPE,
};

struct Descriptor(PSECURITY_DESCRIPTOR);

impl Drop for Descriptor {
    fn drop(&mut self) {
        // SAFETY: Both Win32 calls below allocate a single LocalFree-owned descriptor.
        unsafe {
            LocalFree(self.0);
        }
    }
}

pub(super) fn create_private(path: &Path) -> io::Result<File> {
    // A protected DACL with full access for the file owner alone.
    create_with_acl(path, "D:P(A;;FA;;;OW)")
}

fn create_with_acl(path: &Path, acl: &str) -> io::Result<File> {
    let mut name: Vec<_> = path.as_os_str().encode_wide().collect();
    if name.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid identity path",
        ));
    }
    name.push(0);
    let acl: Vec<_> = acl.encode_utf16().chain([0]).collect();
    let mut sd = Descriptor(null_mut());
    // SAFETY: Both strings are NUL-terminated. The descriptor lives through CreateFileW.
    unsafe {
        if ConvertStringSecurityDescriptorToSecurityDescriptorW(
            acl.as_ptr(),
            SDDL_REVISION_1,
            &mut sd.0,
            null_mut(),
        ) == 0
        {
            return Err(io::Error::last_os_error());
        }
        let attrs = SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: sd.0,
            bInheritHandle: 0,
        };
        let handle = CreateFileW(
            name.as_ptr(),
            GENERIC_READ | GENERIC_WRITE,
            FILE_SHARE_READ | FILE_SHARE_DELETE,
            &attrs,
            CREATE_NEW,
            FILE_ATTRIBUTE_NORMAL,
            null_mut(),
        );
        if handle == INVALID_HANDLE_VALUE {
            return Err(io::Error::last_os_error());
        }
        Ok(File::from_raw_handle(handle))
    }
}

pub(super) fn check_private(file: &File, meta: &Metadata) -> anyhow::Result<()> {
    anyhow::ensure!(
        meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT == 0,
        "relay identity must not be a reparse point"
    );
    let mut sd = Descriptor(null_mut());
    let mut owner = null_mut();
    let mut acl = null_mut();
    // SAFETY: GetSecurityInfo returns the owner, ACL and ACEs inside the
    // descriptor. Keep it alive while checking each typed access entry.
    unsafe {
        let result = GetSecurityInfo(
            file.as_raw_handle(),
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
            &mut owner,
            null_mut(),
            &mut acl,
            null_mut(),
            &mut sd.0,
        );
        if result != 0 {
            return Err(io::Error::from_raw_os_error(result as i32).into());
        }
        anyhow::ensure!(
            !owner.is_null() && !acl.is_null(),
            "missing private key access controls"
        );
        for i in 0..(*acl).AceCount {
            let mut entry = null_mut();
            if GetAce(acl, u32::from(i), &mut entry) == 0 {
                return Err(io::Error::last_os_error().into());
            }
            let header = &*entry.cast::<ACE_HEADER>();
            anyhow::ensure!(
                u32::from(header.AceType) == ACCESS_ALLOWED_ACE_TYPE,
                "expected a private key ACL with only explicit access grants"
            );
            let sid = (&raw mut (*entry.cast::<ACCESS_ALLOWED_ACE>()).SidStart).cast();
            anyhow::ensure!(
                EqualSid(sid, owner) != 0
                    || IsWellKnownSid(sid, WinCreatorOwnerRightsSid) != 0
                    || IsWellKnownSid(sid, WinLocalSystemSid) != 0
                    || IsWellKnownSid(sid, WinBuiltinAdministratorsSid) != 0,
                "limit relay key access to the owner, SYSTEM and Administrators"
            );
        }
    }
    Ok(())
}

#[test]
fn refuses_an_empty_file_with_public_access_before_writing_key_material() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let file = create_with_acl(&dir.path().join("empty"), "D:P(A;;FA;;;WD)")?;
    assert!(check_private(&file, &file.metadata()?).is_err());
    Ok(())
}
