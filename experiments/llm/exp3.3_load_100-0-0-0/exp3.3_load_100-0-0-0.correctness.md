# Reviewed correctness: exp3.3_load_100-0-0-0

Reported in the paper as: Figure 2: load share (7.5).

Committed Attest answers: 500 (GSM8K-Platinum 167, MATH 167, SQuAD 166).
Strict correctness (the benchmark's own scorer, as in the run's summary.txt and analyze.txt): 449 / 500 (89.8%).

## The 51 answers strict scoring counts wrong

Each is settled by the first check that accepts it, in this order; an answer no check accepts is wrong. These are this run's rows of attest_strict_misses.csv.

### Accepted by the protocol's matcher (validator.SameAnswer) (42)

| task | sample | question | answer | gold | verdict | reason |
|---|---|---|---|---|---|---|
| 65 | squad-005461 | Who designed the new Medieval and Renaissance galleries which opened in 2009? | McInnes Usher McKnight Architects (MUMA) | McInnes Usher McKnight Architects \| Gareth Hoskins was responsible for contemporary and architecture, Softroom, Islamic Middle East and the Members' Room, McInnes Usher McKnight Architects | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 72 | squad-005778 | When did ABC and Disney's television relationship lapse? | in 1961 | 1961 | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 84 | squad-004479 | How big can ctenophora grow? | up to 1.5 m (4 ft 11 in) | 1.5 m (4 ft 11 in) \| a few millimeters to 1.5 m | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 96 | squad-010094 | Where is the George W. Bush Presidential library? | at Southern Methodist University | Southern Methodist University | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 108 | squad-006883 | What should be the main goal of not using punishment in a just system? | do more harm than good | would do more harm than good \| whether it would do more harm than good \| it focuses attention on the threat of punishment and not the moral reasons to follow this law \| whether it would do more harm than good. | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 129 | math-000351 | If $\lceil x\rceil+\lfloor x\rfloor+x=4.8$, solve for $x$. | \(\frac{9}{5}\) | 1.8 | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 132 | squad-002442 | How many hymns of Luther were included in the Achtliederbuch? | four of eight songs | four | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 156 | squad-004974 | How much of Paris' population was killed by the plague? | Half of Paris's population | Half of Paris's population of 100,000 people \| 100,000 \| Half | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 233 | squad-000716 | Who tackled Mike Tolbert and caused a fumble? | safety Darian Stewart | Darian Stewart \| Stewart | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 240 | squad-008746 | Where does the diatom endosymbiont store starch? | in the dinophyte host's cytoplasm | granules in the dinophyte host's cytoplasm \| in the dinophyte host | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 264 | squad-007375 | What can work to even the distribution of wealth? | steeper tax progressivity | social spending \| steeper tax progressivity applied to social spending | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 300 | squad-009557 | When was there a reduction in the number of Scottish MPs? | prior to the 2005 reduction | 2005 | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 312 | squad-001955 | If a detention requires a pupil to just sit there, how are they required to sit? | sit quietly | quietly | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 336 | squad-005349 | How many cathedrals does Newcastle have? | three cathedrals | three | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 401 | squad-005017 | Recently a more detailed model of the Earth was developed. Seismologists were able to create this using images of what from the interior of the Earth? | wave speeds inside the earth | wave speeds | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 484 | math-004552 | A line has slope $-\frac{7}{4}.$  Which of the following vectors are possible direction vectors for the line? [asy] usepackage("amsmath"); unitsize(1 cm); pair x = (3,0), y = (0,2); label("(A) $\begin{pmatrix} 4 \\ 7 \end{pmatrix}$", y); label("(B) $\begin{pmatrix} 7 \\ 4 \end{pmatrix}$", x + y); label("(C) $\begin{pmatrix} -4/7 \\ 1 \end{pmatrix}$", 2*x + y); label("(D) $\begin{pmatrix} 1 \\ 7/4 \end{pmatrix}$", 3*x + y); label("(E) $\begin{pmatrix} 14 \\ -8 \end{pmatrix}$", (0,0)); label("(F) $\begin{pmatrix} -12 \\ 21 \end{pmatrix}$", x); label("(G) $\begin{pmatrix} -2 \\ -7/2 \end{pmatrix}$", 2*x); label("(H) $\begin{pmatrix} -1/3 \\ 7/12 \end{pmatrix}$", 3*x); [/asy] Enter the letters of the correct options, separated by commas. | C, F, H | \text{C, F, H} | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 496 | math-002085 | The two externally tangent circles each have a radius of 1 unit. Each circle is tangent to three sides of the rectangle. What is the area of the shaded region? Express your answer in terms of $\pi$. [asy]import graph; defaultpen(linewidth(.8pt)); fill((-40,20)--(40,20)--(40,-20)--(-40,-20)--cycle,gray); fill(Circle((-20,0),20),white); fill(Circle((20,0),20),white); draw((-40,20)--(40,20)--(40,-20)--(-40,-20)--cycle); draw(Circle((-20,0),20)); draw(Circle((20,0),20)); [/asy] | \(\boxed{8-2\pi}\) | 8-2\pi | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 509 | squad-002088 | What area differs from other areas in the United Kingdom regarding education? | Education in Wales | Wales | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 516 | squad-008777 | How is most plants' cpDNA arranged? | most cpDNA is circular | circular | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 521 | squad-000862 | How many rooms does the Warsaw Historical Museum have? | 60 rooms | 60 | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 557 | squad-003677 | In what group of compounds is oxygen a necessary part? | organic compounds that contain oxygen | organic compounds \| organic \| solvents \| organic solvents | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 593 | squad-000214 | How many punts did Ted Ginn Jr. return? | 27 punts | 27 | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 624 | squad-001079 | Who was the leader when the Franks entered the Euphrates valley? | A Norman named Oursel | Oursel | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 629 | squad-000239 | How many forced fumbles did Thomas Davis have? | four forced fumbles | four \| 5½ | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 681 | math-004621 | Find the mid-point of the line segment with end-points $(7,-3,2)$ and $(4,1,0).$ | \(\left(\frac{11}{2},-1,1\right)\) | \left( \frac{11}{2}, -1, 1 \right) | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 708 | squad-000175 | How many NFL teams have gone 15-1 in one season? | six teams | six | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 713 | squad-004460 | In what year did the Amazon experience its worst drought of recent history? | In 2005 | 2005 | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 749 | squad-000798 | How many teams has Manning won the Super Bowl with? | two different teams | two | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 756 | squad-010459 | What space-time path is seen as a curved line in space? | the straight line path in space-time | ballistic trajectory \| path between two space-time events \| straight lines \| the shortest space-time path between two space-time events. | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 784 | math-002737 | Determine if the graph of the equation below is a parabola, circle, ellipse, hyperbola, point, line, two lines, or empty. $(x-3)^2 + y^2 = 10$ | Circle | \text{circle} | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 792 | squad-007421 | What has had a negative impact on the labor markets in the US? | decline of organized labor in the United States | decline of organized labor | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 808 | math-003092 | Kim's birthday was 200 days ago. Today is Wednesday. On what day of the week did his birthday fall? | Saturday | \text{Saturday} | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 820 | math-000315 | Which of the following has the least value? $$A=\sqrt{2}, \quad B=\sqrt[4]{4}, \quad C=\sqrt[8]{8}.$$ Enter your answer as $A$, $B$, or $C$. | $C$ | C | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 832 | math-004748 | For real numbers $t,$ the point \[(x,y) = (5 \cos 2t, 3 \sin 2t)\]is plotted.  All the plotted points lie on what kind of curve? (A) Line (B) Circle (C) Parabola (D) Ellipse (E) Hyperbola Enter the letter of the correct option. | D | \text{(D)} | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 864 | squad-005596 | Approximately how many silver and gold objects does the V&A have it its collection? | over 10,000 objects | over 10,000 | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 929 | squad-002217 | When were some of Luther's best-known works published? | in 1520 | 1520 \| To the Christian Nobility of the German Nation, On the Babylonian Captivity of the Church, and On the Freedom of a Christian. | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 940 | math-002953 | Let $f(x)$ be an even function, and let $g(x)$ be an odd function.  Is $f(x) g(x)$ even, odd, or neither? Enter "odd", "even", or "neither". | odd | \text{odd} | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 941 | squad-000040 | How many teams have played in the Super Bowl eight times? | four teams | 4 \| four | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 948 | squad-005439 | Where on the side are the two Cast Courts located? | to the southeast of the garden | southeast of the garden \| the southeast of the garden (the site of the "Brompton Boilers"), | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 965 | squad-008000 | What does the Urban Education Institute help run? | four public charter schools on the South Side of Chicago | four public charter schools \| public charter schools on the South Side of Chicago | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 981 | math-001760 | The points $A(2,5), B(6,5), C(5,2)$ and $D(1,2)$ are the vertices of a parallelogram. If the parallelogram is translated down 2 units and right three units, what will be the coordinates of the final image of point $B$? | \((9,3)\) | (9, 3) | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |
| 996 | squad-005496 | Most of the Chinese works of art in the Far Eastern collections date from which two dynasties? | Ming and Qing dynasties | Ming and Qing | correct | the protocol's matcher (validator.SameAnswer) accepts it as the gold |

### Accepted by a normalization rule (5)

| task | sample | question | answer | gold | verdict | reason |
|---|---|---|---|---|---|---|
| 352 | math-004118 | Convert $\frac{60}{7}$ to a mixed number. | \(8\frac{4}{7}\) | 8\frac47 | correct | the gold's value once LaTeX, fraction forms, units and separators are normalized |
| 381 | math-002549 | Find all solutions to the equation \[\frac{\left(\frac{x}{x+1}\right)^2 + 11}{\left(\frac{x}{x+1}\right)^2 + 1} = 2.\]Enter all the solutions, separated by commas. | \(-\frac{3}{2}, -\frac{3}{4}\) | -\tfrac34 | correct | an answer the gold leaves out but the problem admits — y = (x/(x+1))^2 gives y = 9, so x/(x+1) = ±3: x = -3/2 and x = -3/4 both solve it; the gold lists only -3/4 |
| 405 | math-002327 | Compute $a+b+c,$ given that $a,$ $b,$ and $c$ are the roots of \[\frac{1}{x} + 5x^2 = 6x - 24.\] | \(\frac{6}{5}\) | \frac65 | correct | the gold's value once LaTeX, fraction forms, units and separators are normalized |
| 873 | math-002163 | Find the real roots of \[(x - 7)(x - 3)(x + 1)(x + 5) = 1680.\] | \(\boxed{x=-7,\ 9}\) | 9,-7 | correct | the gold's value once LaTeX, fraction forms, units and separators are normalized |
| 989 | squad-006729 | Le Grande also wrote that defining the term civil disobedience so difficult it could be described as? | extremely difficult, if not impossible | impossible \| a maze of semantical problems and grammatical niceties | correct | 'if not X' contains the gold X |

### Accepted on hand review (4)

| task | sample | question | answer | gold | verdict | reason |
|---|---|---|---|---|---|---|
| 245 | squad-002346 | What was Luther's marriage seen as by others? | reckless | seal of approval \| seal of approval on clerical marriage | correct | ambiguous: 'seen as by others' — the wedding 'set the seal of approval on clerical marriage' (the gold), and Melanchthon 'called it reckless'; both are in the passage |
| 408 | squad-008779 | What shows us lost chloroplasts? | the genes it donated to the former host's nucleus persist | Endosymbiotic gene transfer | correct | the passage: 'Endosymbiotic gene transfer is how we know …: the genes it donated to the former host's nucleus persist, providing evidence' — the evidence itself |
| 449 | squad-006469 | How does adaptive/acquired immunity help in the future? | leading to an enhanced response to subsequent encounters with that same pathogen | creates immunological memory \| immunological memory | correct | the passage: immunity 'creates immunological memory …, leading to an enhanced response to subsequent encounters with that same pathogen' — the effect, where the gold gives the mechanism |
| 701 | squad-003521 | Granite is made up largely of what chemical compound? | silica SiO₂ | oxides of silicon \| silicon | correct | the passage: 'oxides of silicon (silica SiO 2, as found in granite …)' — silica is the oxide |

## Final correctness

| benchmark | answers | strict | reviewed |
|---|---|---|---|
| GSM8K-Platinum | 167 | 167 (100.0%) | 167 (100.0%) |
| MATH | 167 | 153 (91.6%) | 167 (100.0%) |
| SQuAD | 166 | 129 (77.7%) | 166 (100.0%) |
| **all** | **500** | **449 (89.8%)** | **500 (100.0%)** |

**Reviewed correctness: 500 of 500 committed Attest answers, 100.0%.**
