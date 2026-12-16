import sys
from pathlib import Path
from typing import BinaryIO

if sys.platform == "win32":
    import ctypes
    import msvcrt
    import time
    from ctypes import byref, c_void_p, create_string_buffer, windll
    from ctypes.wintypes import DWORD, HANDLE

    TOKEN_QUERY = 8
    TOKEN_USER = 1
    LOCAL_SYSTEM = 22
    ADMINISTRATORS = 26
    FILE_OBJECT = 1
    OWNER_AND_DACL = 5
    DENY_ACE = 1
    ALLOW_ACE = 0
    WRITE_OR_DELETE = 0x500D0156

    def trusted_owner(path: Path) -> bool:
        security = windll.advapi32
        kernel = windll.kernel32
        token = HANDLE()
        descriptor = c_void_p()
        owner = c_void_p()
        acl = c_void_p()
        if not security.OpenProcessToken(HANDLE(-1), TOKEN_QUERY, byref(token)):
            return False
        try:
            size = DWORD()
            security.GetTokenInformation(token, TOKEN_USER, None, 0, byref(size))
            user = create_string_buffer(size.value)
            if not security.GetTokenInformation(token, TOKEN_USER, user, size, byref(size)):
                return False
            sid = c_void_p.from_buffer(user)

            def allowed(identity: c_void_p) -> bool:
                return bool(
                    security.EqualSid(identity, sid)
                    or security.IsWellKnownSid(identity, LOCAL_SYSTEM)
                    or security.IsWellKnownSid(identity, ADMINISTRATORS)
                )

            if security.GetNamedSecurityInfoW(
                str(path),
                FILE_OBJECT,
                OWNER_AND_DACL,
                byref(owner),
                None,
                byref(acl),
                None,
                byref(descriptor),
            ):
                return False
            if not owner.value or not acl.value or not allowed(owner):
                return False
            count = ctypes.c_ushort.from_address(acl.value + 4).value
            for index in range(count):
                ace = c_void_p()
                if not security.GetAce(acl, index, byref(ace)) or ace.value is None:
                    return False
                kind = ctypes.c_ubyte.from_address(ace.value).value
                if kind == DENY_ACE:
                    continue
                if kind != ALLOW_ACE:
                    return False
                rights = DWORD.from_address(ace.value + 4).value
                if rights & WRITE_OR_DELETE and not allowed(c_void_p(ace.value + 8)):
                    return False
            return True
        finally:
            if descriptor.value:
                kernel.LocalFree(descriptor)
            kernel.CloseHandle(token)

    def read_pipe(stream: BinaryIO, deadline: float, limit: int) -> bytes:
        handle = HANDLE(msvcrt.get_osfhandle(stream.fileno()))
        data = bytearray()
        while time.monotonic() < deadline and len(data) <= limit:
            available = DWORD()
            if not windll.kernel32.PeekNamedPipe(handle, None, 0, None, byref(available), None):
                return bytes(data)
            if available.value:
                data.extend(stream.read(min(available.value, 8192)))
            else:
                time.sleep(0.01)
        return b""
