//! Utility functions shared across the application

use base64::Engine;
use uuid::Uuid;

/// Generate a random WebSocket key for the Sec-WebSocket-Key header
/// Returns a base64-encoded 16-byte random nonce as required by RFC 6455
pub fn generate_websocket_key() -> String {
    // Generate 16 random bytes using UUID's random bytes
    let uuid_bytes = Uuid::new_v4().into_bytes();
    base64::engine::general_purpose::STANDARD.encode(uuid_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_generate_websocket_key() {
        // Test that we generate valid base64 strings
        let key1 = generate_websocket_key();
        let key2 = generate_websocket_key();

        // Keys should be different each time
        assert_ne!(key1, key2);

        // Keys should be valid base64 and decode to 16 bytes
        let decoded1 = base64::engine::general_purpose::STANDARD
            .decode(&key1)
            .expect("Key should be valid base64");
        let decoded2 = base64::engine::general_purpose::STANDARD
            .decode(&key2)
            .expect("Key should be valid base64");

        assert_eq!(decoded1.len(), 16, "Decoded key should be 16 bytes");
        assert_eq!(decoded2.len(), 16, "Decoded key should be 16 bytes");

        // Keys should not be empty or the old hardcoded value
        assert!(!key1.is_empty(), "Key should not be empty");
        assert!(!key2.is_empty(), "Key should not be empty");
        assert_ne!(
            key1, "dGhlIHNhbXBsZSBub25jZQ==",
            "Should not be hardcoded value"
        );
        assert_ne!(
            key2, "dGhlIHNhbXBsZSBub25jZQ==",
            "Should not be hardcoded value"
        );
    }
}
