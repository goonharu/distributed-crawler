# Reference results (single-process crawler, Step 2)

Every distributed run (any N) must reproduce these exactly.

## quotes.toscrape.com
- Base: `https://quotes.toscrape.com/`
- Result: `files: 166   extensions: 2   words: 19339` — `html 164   css 2`
- 216 URLs crawled in 11 BFS rounds (1, 48, 102, 30, 2, 1, 6, 13, 2, 9, 2)
- 50 of them are author links without a trailing slash → `308` redirect →
  not files (Decision 6B); each target counted once
- Thin tail of rounds = pagination chains ("Next →" one round at a time)
- Sequential time: ~61 s (two identical runs)

## Step 3: concurrent (10 workers, one process)
- Same result as Step 2 (verified by `concurrent_matches_sequential` test)
- Same 11 round sizes
- Time: 9.1 s (release) vs ~61 s sequential → ~6.7× speedup
- Model: time ≈ Σ ⌈n_k / 10⌉ × ~0.29 s = 28 waves ≈ 8.1 s + barrier polling
- Depth floor: 11 rounds × ~0.29 s ≈ 3.2 s, regardless of worker count

## quotes.toscrape.com (corrected, Decision 16)
- Base: `https://quotes.toscrape.com/`
- Result: `files: 216   extensions: 2   words: 35882` — `html 214   css 2`
- 266 URLs visited in 12 rounds (1, 48, 110, 62, 8, 1, 6, 14, 3, 10, 2, 1);
  50 of them are `/author/X` → 308 → `http://…/author/X/` redirect stubs (not files)
- Concurrent (10 workers): 10.7 s
- Comparison with a classmate's crawler: same html count (214); they don't follow
  `<link>` (no css), and count 34,354 words (likely whitespace splitting dropping the
  first word of each “quoted” text)

> **Correction (Decision 16):** the first reference run (166 files, 19,339 words)
> was an undercount — the `http://` redirect targets were rejected by the strict
> scope check.

## Step 4: distributed (Redis, N nodes × 10 workers)
- quotes.toscrape.com: `files: 216   extensions: 2   words: 35882` — `html 214   css 2`
  → identical to the single-process reference
- `status` at the end: crawled 266, frontier 0, in flight 0, round 11, files 216, done
- Re-submitting the same URL returns the existing job ID
