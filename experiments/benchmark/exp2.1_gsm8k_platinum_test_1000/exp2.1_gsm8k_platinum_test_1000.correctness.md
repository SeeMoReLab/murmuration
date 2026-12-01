# Reviewed correctness: exp2.1_gsm8k_platinum_test_1000

Reported in the paper as: Table 1.

Committed Attest answers: 1000 (GSM8K-Platinum 1000).
Strict correctness (the benchmark's own scorer, as in the run's summary.txt and analyze.txt): 996 / 1000 (99.6%).

## The 4 answers strict scoring counts wrong

Each is settled by the first check that accepts it, in this order; an answer no check accepts is wrong. These are this run's rows of attest_strict_misses.csv.

### Wrong after review (4)

| task | sample | question | answer | gold | verdict | reason |
|---|---|---|---|---|---|---|
| 221 | gsm8k_platinum-000258 | A landscaping company is delivering flagstones to a customer’s yard. Each flagstone weighs 75 pounds. If the delivery trucks can carry a total weight of 2000 pounds, how many trucks will be needed to transport 80 flagstones in one trip? | 3 | 4 | wrong | a model error |
| 461 | gsm8k_platinum-000536 | Alex is getting ready to attend an event that she has hosted and wants to make sure that she has enough seats for everyone. She invites 100 people via email and each invited person says that they will also invite 2 of their friends. She then calls 10 of her friends to invite them too and 8 of them say they will be bringing their spouses. How many seats will Alex need? | 318 | 319 | wrong | Alex needs a seat too: 319 |
| 796 | gsm8k_platinum-000947 | Richard wants to make a video to share online of him doing a science experiment that creates a fountain of diet soda after placing a specific branded candy inside it. Richard's driveway is 24 feet wide and he wants to put a bottle of soda every 3 feet of the driveway. After starting at the first bottle, it will take Richard 5 seconds to go from one soda bottle to the next, dropping the candy in. How many seconds total will it take Richard to set off all the soda fountains? | 35 | 40 | wrong | a model error |
| 823 | gsm8k_platinum-000978 | Kayla is having her birthday party at a movie theater. The fee to rent the theater is $125 for a party of 20, plus $6 for each additional guest. Kayla invited her 25 classmates and the 7 girls in her dance class, as well as 13 family members. Only 4 people said they could not come. How much will the party cost? | 251 | 257 | wrong | a model error |

## Final correctness

| benchmark | answers | strict | reviewed |
|---|---|---|---|
| GSM8K-Platinum | 1000 | 996 (99.6%) | 996 (99.6%) |
| **all** | **1000** | **996 (99.6%)** | **996 (99.6%)** |

**Reviewed correctness: 996 of 1000 committed Attest answers, 99.6%.**
