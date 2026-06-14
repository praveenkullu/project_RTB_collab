"""
Create stratified development subsets from the full datasets.
Outputs:
  data/avazu/avazu_dev.csv        (100K rows, stratified on click)
  data/talkingdata/td_dev.csv     (50K rows, stratified on is_attributed)

Usage:
  python scripts/subsample_data.py [--avazu-rows 100000] [--td-rows 50000]
"""

import argparse
import os
import sys

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def subsample(input_path: str, output_path: str, n_rows: int, label_col: str) -> None:
    try:
        import pandas as pd
    except ImportError:
        print("ERROR: pandas not installed. Run: pip install pandas")
        sys.exit(1)

    print(f"  Reading {input_path} ...")
    df = pd.read_csv(input_path, dtype=str)
    print(f"  Full dataset: {len(df):,} rows")

    if label_col not in df.columns:
        print(f"  WARNING: label column '{label_col}' not found. Using random sample.")
        sample = df.sample(n=min(n_rows, len(df)), random_state=42)
    else:
        pos = df[df[label_col] == "1"]
        neg = df[df[label_col] == "0"]
        pos_rate = len(pos) / len(df)
        n_pos = max(1, int(n_rows * pos_rate))
        n_neg = n_rows - n_pos
        sample = pd.concat([
            pos.sample(n=min(n_pos, len(pos)), random_state=42),
            neg.sample(n=min(n_neg, len(neg)), random_state=42),
        ]).sample(frac=1, random_state=42).reset_index(drop=True)

    print(f"  Subsample:    {len(sample):,} rows")
    if label_col in df.columns:
        print(f"  Positive rate: {sample[label_col].astype(int).mean():.4f}")

    sample.to_csv(output_path, index=False)
    print(f"  Saved to {output_path}")


def main():
    parser = argparse.ArgumentParser(description="Create dev subsets of RTB datasets")
    parser.add_argument("--avazu-rows", type=int, default=100_000)
    parser.add_argument("--td-rows",    type=int, default=50_000)
    args = parser.parse_args()

    avazu_in  = os.path.join(ROOT_DIR, "data", "avazu", "train.csv")
    avazu_out = os.path.join(ROOT_DIR, "data", "avazu", "avazu_dev.csv")
    td_in     = os.path.join(ROOT_DIR, "data", "talkingdata", "train.csv")
    td_out    = os.path.join(ROOT_DIR, "data", "talkingdata", "td_dev.csv")

    for path in [avazu_in, td_in]:
        if not os.path.exists(path):
            print(f"ERROR: Dataset not found at {path}")
            print("Run scripts/download_data.sh first.")
            sys.exit(1)

    print("==> Subsampling Avazu dataset...")
    subsample(avazu_in, avazu_out, args.avazu_rows, label_col="click")

    print("==> Subsampling TalkingData dataset...")
    subsample(td_in, td_out, args.td_rows, label_col="is_attributed")

    print("\nDone. Dev subsets ready for development.")


if __name__ == "__main__":
    main()
