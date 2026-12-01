# Reviewed correctness: solo_exp2.1_verification_n4_node3

Reported in the paper as: Table 2: single agent.

Committed Attest answers: 1000 (GSM8K-Platinum 334, MATH 333, SQuAD 333).
Strict correctness (the benchmark's own scorer, as in the run's summary.txt and analyze.txt): 929 / 1000 (92.9%).

## The 71 answers strict scoring counts wrong

Each is settled by the first check that accepts it, in this order; an answer no check accepts is wrong. These are this run's rows of attest_strict_misses.csv.

### Accepted by the protocol's matcher (validator.SameAnswer) (58)

| task | sample | question | answer | gold | verdict | reason |
|---|---|---|---|---|---|---|
| 33 | squad-005461 | Who designed the new Medieval and Renaissance galleries which opened in 2009? | McInnes Usher McKnight Architects (MUMA) | McInnes Usher McKnight Architects \| Gareth Hoskins was responsible for contemporary and architecture, Softroom, Islamic Middle East and the Members' Room, McInnes Usher McKnight Architects | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 36 | squad-005778 | When did ABC and Disney's television relationship lapse? | in 1961 | 1961 | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 54 | squad-006883 | What should be the main goal of not using punishment in a just system? | do more harm than good | would do more harm than good \| whether it would do more harm than good \| it focuses attention on the threat of punishment and not the moral reasons to follow this law \| whether it would do more harm than good. | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 120 | squad-008746 | Where does the diatom endosymbiont store starch? | in the dinophyte host's cytoplasm | granules in the dinophyte host's cytoplasm \| in the dinophyte host | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 156 | squad-001955 | If a detention requires a pupil to just sit there, how are they required to sit? | sit quietly | quietly | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 242 | math-004552 | A line has slope $-\frac{7}{4}.$  Which of the following vectors are possible direction vectors for the line? [asy] usepackage("amsmath"); unitsize(1 cm); pair x = (3,0), y = (0,2); label("(A) $\begin{pmatrix} 4 \\ 7 \end{pmatrix}$", y); label("(B) $\begin{pmatrix} 7 \\ 4 \end{pmatrix}$", x + y); label("(C) $\begin{pmatrix} -4/7 \\ 1 \end{pmatrix}$", 2*x + y); label("(D) $\begin{pmatrix} 1 \\ 7/4 \end{pmatrix}$", 3*x + y); label("(E) $\begin{pmatrix} 14 \\ -8 \end{pmatrix}$", (0,0)); label("(F) $\begin{pmatrix} -12 \\ 21 \end{pmatrix}$", x); label("(G) $\begin{pmatrix} -2 \\ -7/2 \end{pmatrix}$", 2*x); label("(H) $\begin{pmatrix} -1/3 \\ 7/12 \end{pmatrix}$", 3*x); [/asy] Enter the letters of the correct options, separated by commas. | C,F,H | \text{C, F, H} | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 261 | squad-000862 | How many rooms does the Warsaw Historical Museum have? | 60 rooms | 60 | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 279 | squad-003677 | In what group of compounds is oxygen a necessary part? | organic compounds that contain oxygen | organic compounds \| organic \| solvents \| organic solvents | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 297 | squad-000214 | How many punts did Ted Ginn Jr. return? | 27 punts | 27 | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 303 | squad-003234 | What German ruler invited Huguenot immigration? | Frederick William, Elector of Brandenburg | Frederick William | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 315 | squad-000239 | How many forced fumbles did Thomas Davis have? | four forced fumbles | four \| 5½ | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 341 | math-004621 | Find the mid-point of the line segment with end-points $(7,-3,2)$ and $(4,1,0).$ | \left(\frac{11}{2},-1,1\right) | \left( \frac{11}{2}, -1, 1 \right) | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 344 | math-004018 | At Price's Market, four oranges cost one dollar. How much, in dollars, will 10 oranges cost at Price's Market? | \frac{5}{2} | \$2.50 | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 354 | squad-000175 | How many NFL teams have gone 15-1 in one season? | six teams | six | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 378 | squad-010459 | What space-time path is seen as a curved line in space? | the straight line path in space-time | ballistic trajectory \| path between two space-time events \| straight lines \| the shortest space-time path between two space-time events. | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 392 | math-002737 | Determine if the graph of the equation below is a parabola, circle, ellipse, hyperbola, point, line, two lines, or empty. $(x-3)^2 + y^2 = 10$ | circle | \text{circle} | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 404 | math-003092 | Kim's birthday was 200 days ago. Today is Wednesday. On what day of the week did his birthday fall? | Saturday | \text{Saturday} | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 410 | math-000315 | Which of the following has the least value? $$A=\sqrt{2}, \quad B=\sqrt[4]{4}, \quad C=\sqrt[8]{8}.$$ Enter your answer as $A$, $B$, or $C$. | C | C | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 416 | math-004748 | For real numbers $t,$ the point \[(x,y) = (5 \cos 2t, 3 \sin 2t)\]is plotted.  All the plotted points lie on what kind of curve? (A) Line (B) Circle (C) Parabola (D) Ellipse (E) Hyperbola Enter the letter of the correct option. | D | \text{(D)} | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 432 | squad-005596 | Approximately how many silver and gold objects does the V&A have it its collection? | over 10,000 objects | over 10,000 | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 462 | squad-003761 | What is the speed limit set to reduce consumption? | 55 mph (about 88 km/h) | 55 mph | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 465 | squad-002217 | When were some of Luther's best-known works published? | in 1520 | 1520 \| To the Christian Nobility of the German Nation, On the Babylonian Captivity of the Church, and On the Freedom of a Christian. | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 470 | math-002953 | Let $f(x)$ be an even function, and let $g(x)$ be an odd function.  Is $f(x) g(x)$ even, odd, or neither? Enter "odd", "even", or "neither". | odd | \text{odd} | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 471 | squad-000040 | How many teams have played in the Super Bowl eight times? | four teams | 4 \| four | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 474 | squad-005439 | Where on the side are the two Cast Courts located? | to the southeast of the garden | southeast of the garden \| the southeast of the garden (the site of the "Brompton Boilers"), | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 491 | math-001760 | The points $A(2,5), B(6,5), C(5,2)$ and $D(1,2)$ are the vertices of a parallelogram. If the parallelogram is translated down 2 units and right three units, what will be the coordinates of the final image of point $B$? | (9,3) | (9, 3) | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 498 | squad-005496 | Most of the Chinese works of art in the Far Eastern collections date from which two dynasties? | Ming and Qing dynasties | Ming and Qing | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 543 | squad-007087 | Granting what status would allow private non-religious schools in the US to receive public funds? | charter status | charter | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 564 | squad-004288 | How many square kilometers of rainforest is covered in the basin? | 5,500,000 square kilometres | 5,500,000 square kilometres (2,100,000 sq mi) are covered by the rainforest. \| 5,500,000 | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 573 | squad-008552 | How many meals a day do normal Kenyans eat? | three meals | three meals in a day \| three | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 579 | squad-002038 | Where are nearly all teachers taught? | in a university or college | a university or college \| university or college | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 588 | squad-004493 | What do Beriods use as teeth? | large, stiffened cilia | groups of large, stiffened cilia \| stiffened cilia | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 596 | math-002561 | The graph of $y = f(x)$ is shown below. [asy] unitsize(0.3 cm); real func(real x) { real y; if (x >= -3 && x <= 0) {y = -2 - x;} if (x >= 0 && x <= 2) {y = sqrt(4 - (x - 2)^2) - 2;} if (x >= 2 && x <= 3) {y = 2*(x - 2);} return(y); } int i, n; for (i = -8; i <= 8; ++i) { draw((i,-8)--(i,8),gray(0.7)); draw((-8,i)--(8,i),gray(0.7)); } draw((-8,0)--(8,0),Arrows(6)); draw((0,-8)--(0,8),Arrows(6)); label("$x$", (8,0), E); label("$y$", (0,8), N); draw(graph(func,-3,3),red); label("$y = f(x)$", (4,-3), UnFill); [/asy] Which is the graph of $y = f(2x + 1)$? [asy] unitsize(0.3 cm); picture[] graf; int i, n; real func(real x) { real y; if (x >= -3 && x <= 0) {y = -2 - x;} if (x >= 0 && x <= 2) {y = sqrt(4 - (x - 2)^2) - 2;} if (x >= 2 && x <= 3) {y = 2*(x - 2);} return(y); } real funca(real x) { return(func(2*x + 1)); } for (n = 1; n <= 5; ++n) { graf[n] = new picture; for (i = -8; i <= 8; ++i) { draw(graf[n],(i,-8)--(i,8),gray(0.7)); draw(graf[n],(-8,i)--(8,i),gray(0.7)); } draw(graf[n],(-8,0)--(8,0),Arrows(6)); draw(graf[n],(0,-8)--(0,8),Arrows(6)); label(graf[n],"$x$", (8,0), E); label(graf[n],"$y$", (0,8), N); } draw(graf[1],graph(funca,-2,1),red); draw(graf[2],shift((1,0))*xscale(2)*graph(func,-3,3),red); draw(graf[3],shift((1/2,0))*xscale(1/2)*graph(func,-3,3),red); draw(graf[4],shift((-1,0))*xscale(1/2)*graph(func,-3,3),red); draw(graf[5],shift((-1,0))*xscale(2)*graph(func,-3,3),red); label(graf[1], "A", (0,-10)); label(graf[2], "B", (0,-10)); label(graf[3], "C", (0,-10)); label(graf[4], "D", (0,-10)); label(graf[5], "E", (0,-10)); add(graf[1]); add(shift((20,0))*(graf[2])); add(shift((40,0))*(graf[3])); add(shift((10,-20))*(graf[4])); add(shift((30,-20))*(graf[5])); [/asy] Enter the letter of the graph of $y = f(2x + 1).$ | A | \text{A} | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 606 | squad-009077 | How can any knot be distinctively indicated? | uniquely expressed as a connected sum of prime knots | as a connected sum of prime knots | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 623 | math-004456 | A line has slope $\frac{2}{5}.$  Which of the following vectors are possible direction vectors for the line? [asy] usepackage("amsmath"); unitsize(1 cm); pair x = (3,0), y = (0,2); label("(A) $\begin{pmatrix} 2 \\ 5 \end{pmatrix}$", y); label("(B) $\begin{pmatrix} 5 \\ 2 \end{pmatrix}$", x + y); label("(C) $\begin{pmatrix} 0 \\ 0 \end{pmatrix}$", 2*x + y); label("(D) $\begin{pmatrix} -2 \\ -5 \end{pmatrix}$", 3*x + y); label("(E) $\begin{pmatrix} -5 \\ -2 \end{pmatrix}$", (0,0)); label("(F) $\begin{pmatrix} 2/5 \\ 1 \end{pmatrix}$", x); label("(G) $\begin{pmatrix} 40 \\ 16 \end{pmatrix}$", 2*x); label("(H) $\begin{pmatrix} 4 \\ 10 \end{pmatrix}$", 3*x); [/asy] Enter the letters of the correct options, separated by commas. | B, E, G | \text{B, E, G} | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 624 | squad-002003 | What does a teacher need to be with regards to their subject matter? | enthusiastic about the subject matter | enthusiastic | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 645 | squad-007142 | How much more land does the school own in Allston than Cambridge? | approximately fifty percent more | approximately fifty percent \| fifty percent \| fifty percent more | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 669 | squad-009349 | What do the Waal and the Nederrijn-Lek discharge throguh? | the former Meuse estuary | Meuse estuary | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 699 | squad-009332 | When did rapid warming begin and help vegetation? | about 13,000 BP | 13,000 BP | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 756 | squad-008027 | The Maroons compete in what league division? | Division III | NCAA's Division III | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 789 | squad-005681 | When did ABC first get in to television broadcasts? | in 1948 | 1948 | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 797 | math-003346 | What positive five-digit whole number with an 8 in the ten-thousands place is a perfect cube? | 85184 | 85,\!184 | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 822 | squad-003957 | Where did Apollo 1's crew conduct tests at Kennedy Space Center? | in the altitude chamber | altitude chamber | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 831 | squad-002109 | Which denomination has more of an individualistic streak? | most Protestant denominations | Protestant | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 846 | squad-007683 | What is the most common length of Doctor Who episodes? | 25-minute episodes | 25-minute | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 855 | squad-002801 | How many BSkyB channels were available to customers prior to October 2005? | three BSkyB channels | three | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 864 | squad-004577 | What makes the tentilla of euplokamis different from other cysippids? | contain striated muscle | they contain striated muscle, \| they contain striated muscle | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 867 | squad-008697 | What makes red algae red? | phycoerytherin | the phycobilin phycoerytherin \| phycobilin phycoerytherin | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 870 | squad-001647 | What type of religious behavior was Tesla against? | religious fanaticism | fanaticism | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 876 | squad-001179 | What remote control vehicle did he make? | wireless controlled boat | boat | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 884 | math-004348 | What is the largest factor of 54,321 that is less than 54,321? | 18107 | 18,\!107 | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 885 | squad-000073 | How many times was the Panthers' quarterback sacked? | seven times | seven | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 888 | squad-005294 | How far is Newcastle's airport from the center of town? | approximately 6 miles (9.7 km) | 6 miles \| 6 | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 960 | squad-009214 | What is the average discharge of the Moselle to the Rhine? | more than 300 m3/s (11,000 cu ft/s) | 300 m3/s (11,000 cu ft/s) \| 300 m3/s | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 963 | squad-002925 | How populous is Victoria compared to other Australian states? | second-most populous state overall | second \| second-most \| second-most populous | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 981 | squad-002637 | What is the lowest ranking one of the counties could have in terms of most populous counties in the United States? | top 15 | 15 \| Riverside | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 990 | squad-000532 | Where was Evan Washburn located while announcing during the game? | on the sidelines | sidelines \| the sidelines | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 996 | squad-007817 | What station did the 20th anniversary special show before being shown on BBC? | PBS stations | PBS | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |

### Accepted by a normalization rule (7)

| task | sample | question | answer | gold | verdict | reason |
|---|---|---|---|---|---|---|
| 176 | math-004118 | Convert $\frac{60}{7}$ to a mixed number. | \(8\frac{4}{7}\) | 8\frac47 | correct | the gold's value once LaTeX, fraction forms, units and separators are normalized |
| 191 | math-002549 | Find all solutions to the equation \[\frac{\left(\frac{x}{x+1}\right)^2 + 11}{\left(\frac{x}{x+1}\right)^2 + 1} = 2.\]Enter all the solutions, separated by commas. | -\frac{3}{2},-\frac{3}{4} | -\tfrac34 | correct | an answer the gold leaves out but the problem admits — y = (x/(x+1))^2 gives y = 9, so x/(x+1) = ±3: x = -3/2 and x = -3/4 both solve it; the gold lists only -3/4 |
| 203 | math-002327 | Compute $a+b+c,$ given that $a,$ $b,$ and $c$ are the roots of \[\frac{1}{x} + 5x^2 = 6x - 24.\] | \(\frac{6}{5}\) | \frac65 | correct | the gold's value once LaTeX, fraction forms, units and separators are normalized |
| 437 | math-002163 | Find the real roots of \[(x - 7)(x - 3)(x + 1)(x + 5) = 1680.\] | \[ \{-7,\,9\} \] | 9,-7 | correct | the gold's value once LaTeX, fraction forms, units and separators are normalized |
| 495 | squad-006729 | Le Grande also wrote that defining the term civil disobedience so difficult it could be described as? | extremely difficult, if not impossible | impossible \| a maze of semantical problems and grammatical niceties | correct | 'if not X' contains the gold X |
| 950 | math-001803 | In right triangle $XYZ$, shown below, what is $\sin{X}$? [asy] draw((0,0)--(10,0)--(3.6,4.8)--cycle,black+linewidth(1)); draw(rightanglemark((0,0),(3.6,4.8),(10,0),20),black+linewidth(1)); label("X",(10,0),E); label("Y",(3.6,4.8),N); label("Z",(0,0),W); label("10",(0,0)--(10,0),S); label("8",(10,0)--(3.6,4.8),NE); [/asy] | \frac{3}{5} | \frac35 | correct | the gold's value once LaTeX, fraction forms, units and separators are normalized |
| 962 | math-001208 | Express $\frac{6!+4!}{5!}$ as a mixed number. | \(6\frac{1}{5}\) | 6\frac15 | correct | the gold's value once LaTeX, fraction forms, units and separators are normalized |

### Accepted on hand review (5)

| task | sample | question | answer | gold | verdict | reason |
|---|---|---|---|---|---|---|
| 123 | squad-002346 | What was Luther's marriage seen as by others? | reckless | seal of approval \| seal of approval on clerical marriage | correct | ambiguous: 'seen as by others' — the wedding 'set the seal of approval on clerical marriage' (the gold), and Melanchthon 'called it reckless'; both are in the passage |
| 225 | squad-006469 | How does adaptive/acquired immunity help in the future? | enhanced response to subsequent encounters | creates immunological memory \| immunological memory | correct | the passage: immunity 'creates immunological memory …, leading to an enhanced response to subsequent encounters with that same pathogen' — the effect, where the gold gives the mechanism |
| 351 | squad-003521 | Granite is made up largely of what chemical compound? | silica SiO2 | oxides of silicon \| silicon | correct | the passage: 'oxides of silicon (silica SiO 2, as found in granite …)' — silica is the oxide |
| 612 | squad-008906 | What is the result of the Calvin cycle? | G3P | unstable six-carbon molecules that immediately break down \| unstable six-carbon molecules | correct | defensible: G3P is the Calvin cycle's sugar output; the gold is the fixation step's immediate product ('The result is unstable six-carbon molecules') |
| 987 | squad-008540 | How well did Kenya do in the Beijing Olympics? | six gold, four silver and four bronze | Africa's most successful nation in the 2008 Olympics \| Africa's most successful nation | correct | how well Kenya did, as the passage gives it: its medal count, or its first clause 'Kenya won several medals during the Beijing Olympics' |

### Wrong after review (1)

| task | sample | question | answer | gold | verdict | reason |
|---|---|---|---|---|---|---|
| 972 | squad-002553 | Other scholars contend that Luther's words lent what element to Christian suspicion of Jews? | a new element | violence | wrong | echoes the question; the element is violence |

## Final correctness

| benchmark | answers | strict | reviewed |
|---|---|---|---|
| GSM8K-Platinum | 334 | 334 (100.0%) | 334 (100.0%) |
| MATH | 333 | 314 (94.3%) | 333 (100.0%) |
| SQuAD | 333 | 281 (84.4%) | 332 (99.7%) |
| **all** | **1000** | **929 (92.9%)** | **999 (99.9%)** |

**Reviewed correctness: 999 of 1000 committed Attest answers, 99.9%.**
