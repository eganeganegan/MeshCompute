use meshffi::c::*;
#[test]
fn null_checks_buffer_ownership_and_abi_layout() {
    assert_eq!(mesh_abi_version_v1() >> 16, 1);
    assert_eq!(std::mem::size_of::<MeshBuffer>(), 24);
    assert_eq!(std::mem::size_of::<MeshReply>(), 72);
    let mut error = MeshBuffer::default();
    let mut id = 0;
    // SAFETY: writable output slots are valid; a null input is deliberately paired
    // with a nonzero length to exercise validation before any dereference.
    let code = unsafe {
        mesh_request_start_v1(
            0,
            std::ptr::null(),
            1,
            std::ptr::null(),
            0,
            &mut id,
            &mut error,
        )
    };
    assert_eq!(code, 2);
    assert_ne!(error.id, 0);
    let mut copied = MeshBuffer {
        data: error.data,
        len: error.len,
        id: error.id,
    };
    // SAFETY: both slots contain library-issued pointer/length/ID triples. The
    // second intentionally repeats an already-freed ID, which is rejected safely.
    unsafe {
        assert_eq!(mesh_buffer_free_v1(&mut error), 0);
        assert_eq!(mesh_buffer_free_v1(&mut copied), 3);
    }
    assert!(error.data.is_null());
}
