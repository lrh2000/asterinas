// SPDX-License-Identifier: MPL-2.0

use super::SyscallReturn;
use crate::{
    prelude::*,
    process::{Uid, posix_thread::ContextPthreadAdminApi},
};

pub(super) fn sys_setuid(uid: i32, ctx: &Context) -> Result<SyscallReturn> {
    if uid == -1 {
        return Err(errno!(EINVAL, "the UID is invalid"));
    }

    let uid = Uid::new(uid.cast_unsigned());
    debug!("uid = {:?}", uid);

    let credentials = ctx.credentials_mut();
    credentials.set_uid(uid)?;

    Ok(SyscallReturn::Return(0))
}
