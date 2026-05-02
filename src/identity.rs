use rand::RngCore;

#[derive(Debug, Clone)]
pub struct Identity {
    node_name: String,
    instance_id: InstanceId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct InstanceId([u8; 16]);

impl Identity {
    pub fn new(node_name: String) -> Self {
        Self {
            node_name,
            instance_id: InstanceId::generate(),
        }
    }

    pub fn node_name(&self) -> &str {
        &self.node_name
    }

    pub fn instance_id(&self) -> &InstanceId {
        &self.instance_id
    }
}

impl InstanceId {
    pub fn generate() -> Self {
        let mut bytes = [0_u8; 16];
        rand::thread_rng().fill_bytes(&mut bytes);
        Self(bytes)
    }

    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    pub const fn as_bytes(&self) -> [u8; 16] {
        self.0
    }

    pub fn as_hex(&self) -> String {
        self.0.iter().map(|byte| format!("{byte:02x}")).collect()
    }
}
