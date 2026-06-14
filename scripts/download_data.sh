#!/usr/bin/env bash
# Download RTB datasets from Kaggle.
# Prerequisites: kaggle CLI configured (~/.kaggle/kaggle.json with API token).
# Manual alternative: download directly from the Kaggle competition pages.

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DATA_DIR="$ROOT_DIR/data"

echo "==> Checking for kaggle CLI..."
if ! command -v kaggle &>/dev/null; then
    echo "ERROR: kaggle CLI not found. Install it with: pip install kaggle"
    echo ""
    echo "Manual download instructions:"
    echo "  1. Avazu CTR:       https://www.kaggle.com/c/avazu-ctr-prediction/data"
    echo "     Save to:         $DATA_DIR/avazu/"
    echo "  2. TalkingData:     https://www.kaggle.com/c/talkingdata-adtracking-fraud-detection/data"
    echo "     Save to:         $DATA_DIR/talkingdata/"
    exit 1
fi

echo "==> Downloading Avazu CTR Prediction dataset..."
mkdir -p "$DATA_DIR/avazu"
kaggle competitions download -c avazu-ctr-prediction -p "$DATA_DIR/avazu"
cd "$DATA_DIR/avazu" && unzip -o "*.zip" && rm -f "*.zip"
echo "    Done: $DATA_DIR/avazu/"

echo "==> Downloading TalkingData Ad Tracking Fraud Detection dataset..."
mkdir -p "$DATA_DIR/talkingdata"
kaggle competitions download -c talkingdata-adtracking-fraud-detection -p "$DATA_DIR/talkingdata"
cd "$DATA_DIR/talkingdata" && unzip -o "*.zip" && rm -f "*.zip"
echo "    Done: $DATA_DIR/talkingdata/"

echo ""
echo "==> Download complete. Run scripts/subsample_data.py to create dev subsets."
