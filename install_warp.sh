#!/bin/bash
set -e

echo "Installing Cloudflare WARP..."
echo ""

# Add Cloudflare GPG key
echo "1. Adding Cloudflare GPG key..."
curl -fsSL https://pkg.cloudflareclient.com/pubkey.gpg | sudo gpg --yes --dearmor --output /usr/share/keyrings/cloudflare-warp-archive-keyring.gpg

# Add repository
echo "2. Adding Cloudflare repository..."
echo "deb [arch=amd64 signed-by=/usr/share/keyrings/cloudflare-warp-archive-keyring.gpg] https://pkg.cloudflareclient.com/ $(lsb_release -cs) main" | sudo tee /etc/apt/sources.list.d/cloudflare-client.list

# Update and install
echo "3. Updating package list and installing WARP..."
sudo apt-get update
sudo apt-get install -y cloudflare-warp

# Register and connect
echo "4. Registering WARP..."
warp-cli registration new

echo "5. Connecting to WARP..."
warp-cli connect

# Wait a moment for connection
sleep 3

# Verify
echo "6. Verifying IPv6 connectivity..."
if ping6 -c 2 google.com; then
    echo ""
    echo "✓ SUCCESS! IPv6 is now working!"
    echo "✓ You can now connect to Supabase from Docker containers"
else
    echo ""
    echo "⚠ IPv6 test failed. You may need to wait a moment for WARP to fully connect."
fi

