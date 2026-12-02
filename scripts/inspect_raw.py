"""Print shape, columns and types of each raw Complete Journey file in data/raw."""
from pathlib import Path

import pyreadr

RAW = Path(__file__).resolve().parent.parent / "data" / "raw"

for f in sorted(RAW.iterdir()):
    for name, df in pyreadr.read_r(str(f)).items():
        print(f"\n=== {f.name} -> {name or f.stem}: {df.shape[0]:,} rows x {df.shape[1]} cols")
        print(df.dtypes.to_string())
        print(df.head(2).to_string())
