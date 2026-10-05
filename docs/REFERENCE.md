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
