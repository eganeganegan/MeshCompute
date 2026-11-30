//! Explicit Metal private-memory staging through a shared host buffer and blits.
//! The adapter owns the buffer and queue so callers cannot race uploads with kernels.
use crate::{DeviceStaging, Endian, Layout, Tensor};
use anyhow::{Result, ensure};
use metal::{Device, MTLCommandBufferStatus, MTLResourceOptions};

pub struct MetalStaging {
    device: Device,
    queue: metal::CommandQueue,
    buffer: metal::Buffer,
    layout: Layout,
}
impl MetalStaging {
    pub fn new(tensor: &Tensor) -> Result<Self> {
        let device =
            Device::system_default().ok_or_else(|| anyhow::anyhow!("Metal device unavailable"))?;
        let queue = device.new_command_queue();
        let buffer = device.new_buffer(
            tensor.bytes().len().max(1) as u64,
            MTLResourceOptions::StorageModePrivate,
        );
        let mut result = Self {
            device,
            queue,
            buffer,
            layout: tensor.layout().clone(),
        };
        result.upload(tensor)?;
        Ok(result)
    }
    /// Adopt a completed accelerator output. The producer command must have
    /// completed and no other queue may access the buffer during staging.
    pub fn from_completed_buffer(buffer: metal::Buffer, layout: Layout) -> Result<Self> {
        ensure!(
            buffer.length() >= layout.byte_len()? as u64,
            "Metal buffer is shorter than tensor layout"
        );
        let device = buffer.device().to_owned();
        let queue = device.new_command_queue();
        Ok(Self {
            device,
            queue,
            buffer,
            layout,
        })
    }
    /// Kernel callers must complete their command buffers before handing the
    /// adapter back to the collective API.
    pub fn buffer(&self) -> &metal::BufferRef {
        &self.buffer
    }
    pub fn device_name(&self) -> &str {
        self.device.name()
    }
    fn wait(command: &metal::CommandBufferRef) -> Result<()> {
        command.commit();
        command.wait_until_completed();
        ensure!(
            command.status() == MTLCommandBufferStatus::Completed,
            "Metal staging command failed"
        );
        Ok(())
    }
}
impl DeviceStaging for MetalStaging {
    fn backend(&self) -> &str {
        "metal-private-blit-v1"
    }
    fn download(&mut self) -> Result<Tensor> {
        let n = self.layout.byte_len()?;
        if n == 0 {
            return Tensor::new(
                self.layout.dtype,
                self.layout.shape.clone(),
                vec![],
                Endian::Little,
            );
        }
        let host = self
            .device
            .new_buffer(n as u64, MTLResourceOptions::StorageModeShared);
        let command = self.queue.new_command_buffer();
        let encoder = command.new_blit_command_encoder();
        encoder.copy_from_buffer(&self.buffer, 0, &host, 0, n as u64);
        encoder.end_encoding();
        Self::wait(command)?;
        // SAFETY: the command completed, host is shared storage of n bytes, and
        // the owned buffer remains alive throughout this copy. No alias escapes.
        let bytes = unsafe { std::slice::from_raw_parts(host.contents().cast::<u8>(), n) }.to_vec();
        Tensor::new(
            self.layout.dtype,
            self.layout.shape.clone(),
            bytes,
            if cfg!(target_endian = "little") {
                Endian::Little
            } else {
                Endian::Big
            },
        )
    }
    fn upload(&mut self, tensor: &Tensor) -> Result<()> {
        ensure!(
            tensor.layout() == &self.layout,
            "Metal upload layout mismatch"
        );
        let n = tensor.bytes().len();
        if n == 0 {
            return Ok(());
        }
        let native = tensor.export(if cfg!(target_endian = "little") {
            Endian::Little
        } else {
            Endian::Big
        });
        let host = self.device.new_buffer_with_data(
            native.as_ptr().cast(),
            n as u64,
            MTLResourceOptions::StorageModeShared,
        );
        let command = self.queue.new_command_buffer();
        let encoder = command.new_blit_command_encoder();
        encoder.copy_from_buffer(&host, 0, &self.buffer, 0, n as u64);
        encoder.end_encoding();
        Self::wait(command)
    }
}
