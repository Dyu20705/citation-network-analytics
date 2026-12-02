# Citation Influence & Ranking Comparison

- **Run ID:** `20261201T153107Z-unknown-103542e0-cb26-4124-bd7a-9eb01263e851`
- **Total valid papers:** 3,079,007
- **Papers with non-null `n_citation_source`:** 3,079,007
- **Papers with null `n_citation_source`:** 0

## Metric Definitions & Distinctions

- `n_citation_source`: Upstream metadata citation count from AMiner V10 (may include external citations outside the internal V10 subset; null values are excluded from correlation and ranked last).
- `in_degree`: Exact count of internal directed edges `citing_paper_id -> cited_paper_id` targeting `paper_id`.
- `pagerank`: Iterative directed PageRank (`d=0.85`), weighting incoming citations by the citing paper's own PageRank and out-degree.

## Pearson Correlations

- `n_citation_source` vs `in_degree` (over 3,079,007 non-null papers): **0.8692**
- `in_degree` vs `pagerank` (over 3,079,007 papers): **0.5211**
- `n_citation_source` vs `pagerank` (over 3,079,007 non-null papers): **0.4952**

## Top 20 by `n_citation_source`

| # | paper_id | year | n_citation_source | in_degree | pagerank | title |
|---:|---|---|---|---|---|---|
| 1 | 6a6b9aa6-683f-4c7c-b06e-9c3018d10fd3 | 1989 | 73362 | 13267 | 6.388056e-04 | Genetic Algorithms in Search, Optimization and Machine Learn |
| 2 | b944f77f-113b-4a02-ae5e-d4a124b8fd5b | 2004 | 42508 | 16229 | 1.877854e-04 | Distinctive Image Features from Scale-Invariant Keypoints |
| 3 | ac744614-9003-4ccb-93bf-2fe5b1ef4166 | 2000 | 34288 | 716 | 3.143226e-05 | Bowling alone: the collapse and revival of American communit |
| 4 | c1b6b493-01ef-420f-be44-7bacfe34e846 | 2011 | 33016 | 13475 | 1.864045e-04 | LIBSVM: A library for support vector machines |
| 5 | e0f3a738-4ab2-40d1-ba44-506d81c1d230 | 1999 | 29285 | 5483 | 1.233513e-04 | Reinforcement Learning: An Introduction |
| 6 | f6bd8b64-684d-429a-aab5-8ff3a2c23cd6 | 2001 | 28679 | 7968 | 9.850112e-05 | Random Forests |
| 7 | 9d912297-e52f-4ab6-add4-633e0f263933 | 1989 | 27068 | 6524 | 1.369641e-04 | Perceived usefulness, perceived ease of use, and user accept |
| 8 | 0d4d0363-07b5-43b6-976d-955e96044709 | 1999 | 26357 | 3983 | 1.502494e-04 | Ad-hoc on-demand distance vector routing |
| 9 | 50dd56db-151d-4d62-8576-65f0ef6f381b | 1995 | 26114 | 6683 | 2.218237e-04 | Support-Vector Networks |
| 10 | e07c17af-995e-477a-9808-cb8ef7f8d7e1 | 1985 | 25835 | 4323 | 1.743372e-04 | Fuzzy identification of systems and its applications to mode |
| 11 | 59af7e25-c0ee-4af5-acea-a58dfe4ccac4 | 2004 | 24381 | 1244 | 3.257881e-05 | MapReduce: simplified data processing on large clusters |
| 12 | a2e6cb5d-cdfa-4445-967d-dd07267df552 | 2002 | 24300 | 172 | 4.278132e-06 | The Protein Data Bank. |
| 13 | 65d5ccdc-7022-45b0-adf9-0385273b1283 | 2002 | 24245 | 6696 | 9.510884e-05 | A fast and elitist multiobjective genetic algorithm: NSGA-II |
| 14 | 7ccbdf09-a84e-4ad2-ab20-cb28b6c41155 | 1989 | 24182 | 4037 | 3.012937e-04 | A theory for multiresolution signal decomposition: the wavel |
| 15 | e2f7a74a-8430-4463-94ce-fe85dfd309f9 | 2012 | 22884 | 5094 | 3.604501e-05 | ImageNet Classification with Deep Convolutional Neural Netwo |
| 16 | dd83785a-dd19-41e3-9b25-ebabbd48d336 | 2005 | 22795 | 8477 | 7.738115e-05 | Histograms of oriented gradients for human detection |
| 17 | 1c63e1d5-b963-455b-829d-e4f3eb63a36a | 1988 | 21256 | 5973 | 3.303429e-04 | Snakes: Active Contour Models |
| 18 | f56b877b-4060-4754-b303-e8140968544c | 2006 | 20915 | 6079 | 1.033502e-04 | Compressed sensing |
| 19 | e75d8e62-a86d-4241-953f-1b315005d920 | 1986 | 20878 | 4793 | 3.041828e-04 | Introduction to Modern Information Retrieval |
| 20 | 8a408df6-2ae6-45a4-afb5-ca95bc7dc664 | 2007 | 20580 | 355 | 5.423277e-06 | Clustal W and Clustal X version 2.0 |

## Top 20 by `in_degree`

| # | paper_id | year | n_citation_source | in_degree | pagerank | title |
|---:|---|---|---|---|---|---|
| 1 | b944f77f-113b-4a02-ae5e-d4a124b8fd5b | 2004 | 42508 | 16229 | 1.877854e-04 | Distinctive Image Features from Scale-Invariant Keypoints |
| 2 | c1b6b493-01ef-420f-be44-7bacfe34e846 | 2011 | 33016 | 13475 | 1.864045e-04 | LIBSVM: A library for support vector machines |
| 3 | 6a6b9aa6-683f-4c7c-b06e-9c3018d10fd3 | 1989 | 73362 | 13267 | 6.388056e-04 | Genetic Algorithms in Search, Optimization and Machine Learn |
| 4 | dd83785a-dd19-41e3-9b25-ebabbd48d336 | 2005 | 22795 | 8477 | 7.738115e-05 | Histograms of oriented gradients for human detection |
| 5 | f6bd8b64-684d-429a-aab5-8ff3a2c23cd6 | 2001 | 28679 | 7968 | 9.850112e-05 | Random Forests |
| 6 | 62549bc2-e0b3-46e8-8d32-390dded105d5 | 1993 | 6906 | 6906 | 2.034259e-04 | C4.5: Programs for Machine Learning |
| 7 | 65d5ccdc-7022-45b0-adf9-0385273b1283 | 2002 | 24245 | 6696 | 9.510884e-05 | A fast and elitist multiobjective genetic algorithm: NSGA-II |
| 8 | 50dd56db-151d-4d62-8576-65f0ef6f381b | 1995 | 26114 | 6683 | 2.218237e-04 | Support-Vector Networks |
| 9 | d3e00e7e-1c64-4d7a-b2b2-1ad98ba4c706 | 1988 | 6589 | 6589 | 3.386236e-04 | Probabilistic Reasoning in Intelligent Systems: Networks of  |
| 10 | 9d912297-e52f-4ab6-add4-633e0f263933 | 1989 | 27068 | 6524 | 1.369641e-04 | Perceived usefulness, perceived ease of use, and user accept |
| 11 | ebfca554-7a3c-4597-954b-07336a2e3030 | 1981 | 7889 | 6354 | 2.419004e-04 | Random sample consensus: a paradigm for model fitting with a |
| 12 | f56b877b-4060-4754-b303-e8140968544c | 2006 | 20915 | 6079 | 1.033502e-04 | Compressed sensing |
| 13 | 4c36f482-1f7d-4a6c-a6f9-2e0a5b7056a4 | 2003 | 9878 | 5975 | 1.454087e-04 | Chord: a scalable peer-to-peer lookup protocol for Internet  |
| 14 | 1c63e1d5-b963-455b-829d-e4f3eb63a36a | 1988 | 21256 | 5973 | 3.303429e-04 | Snakes: Active Contour Models |
| 15 | 8026f56a-a93e-4933-8ead-c9aa9e3f0498 | 2009 | 16624 | 5847 | 5.905260e-05 | The WEKA data mining software: an update |
| 16 | 7f1214b2-e070-4ff2-a5d3-647e7c16c2d7 | 2004 | 15479 | 5713 | 6.018643e-05 | Image quality assessment: from error visibility to structura |
| 17 | e0f3a738-4ab2-40d1-ba44-506d81c1d230 | 1999 | 29285 | 5483 | 1.233513e-04 | Reinforcement Learning: An Introduction |
| 18 | ecd6a845-8439-49b0-abe8-f71fff81da23 | 1993 | 20548 | 5480 | 1.724111e-04 | Mining association rules between sets of items in large data |
| 19 | c7e4e04b-45da-4bae-8c8a-d17ca0087361 | 1998 | 15600 | 5333 | 1.688330e-04 | The anatomy of a large-scale hypertextual Web search engine |
| 20 | e649a9fd-f6d9-4aac-b428-29b82c20a484 | 2001 | 16578 | 5200 | 8.540655e-05 | Rapid object detection using a boosted cascade of simple fea |

## Top 20 by `pagerank`

| # | paper_id | year | n_citation_source | in_degree | pagerank | title |
|---:|---|---|---|---|---|---|
| 1 | a662a4e7-415e-417e-8a8f-fe085d7e487f | 1974 | 13227 | 3888 | 9.025887e-04 | The Design and Analysis of Computer Algorithms |
| 2 | 8d09527f-b5ad-4902-ba34-5583f6759d3b | 1971 | 7314 | 1917 | 8.846369e-04 | The complexity of theorem-proving procedures |
| 3 | b0f6455a-6f99-42c5-8502-4fa535768ceb | 1959 | 1904 | 658 | 8.225752e-04 | Finite automata and their decision problems |
| 4 | ca394e6a-59e0-466c-a66a-d976555db689 | 1976 | 17064 | 4060 | 7.986475e-04 | New Directions in Cryptography |
| 5 | 1cecb6af-a150-4abe-a950-6ceab75d015f | 1959 | 299 | 132 | 6.939562e-04 | The reduction of two-way automata to one-way automata |
| 6 | 3fb43b00-905c-4a08-934d-198ea4eb66c3 | 1978 | 18861 | 4511 | 6.548245e-04 | A method for obtaining digital signatures and public-key cry |
| 7 | 30d6974a-89c0-45c6-b7d1-31385ce46166 | 1959 | 896 | 190 | 6.391939e-04 | Computability and Unsolvability. |
| 8 | 6a6b9aa6-683f-4c7c-b06e-9c3018d10fd3 | 1989 | 73362 | 13267 | 6.388056e-04 | Genetic Algorithms in Search, Optimization and Machine Learn |
| 9 | 172f9f68-8417-43bb-8fe5-b377d569f6b6 | 2010 | 11580 | 3807 | 6.056930e-04 | Reducibility Among Combinatorial Problems |
| 10 | 7dac4219-13e1-4000-9c51-108613ffa362 | 1969 | 798 | 164 | 5.666210e-04 | Picture Processing by Computer |
| 11 | 093cf9fe-6fda-4495-9e89-acef614d0453 | 1971 | 222 | 222 | 5.485136e-04 | Edge and Curve Detection for Visual Scene Analysis |
| 12 | e930195e-baa4-4d42-9d5f-e042fcaf5a9e | 1970 | 7295 | 2295 | 5.192653e-04 | A relational model of data for large shared data banks |
| 13 | 2a3d899a-a7dd-4f7a-833c-761e80e72cbc | 1963 | 34 | 34 | 5.110834e-04 | The Illinois Pattern Recognition Computer-ILLIAC III |
| 14 | c0a69970-4b14-492a-adcc-6928988a9f2a | 1960 | 2535 | 1105 | 4.536376e-04 | A Computing Procedure for Quantification Theory |
| 15 | b49c1e2b-0cd0-4950-a724-00c698e5b49d | 1986 | 19320 | 4703 | 4.509671e-04 | Induction of Decision Trees |
| 16 | 112eeff7-c265-4808-aef5-55f592540e40 | 1965 | 4013 | 1518 | 4.138216e-04 | A Machine-Oriented Logic Based on the Resolution Principle |
| 17 | a65f8b98-f68e-4f2e-8eb9-1e7b1cde5456 | 1965 | 179 | 57 | 3.543083e-04 | Segmentation and the Design of Multiprogrammed Computer Syst |
| 18 | 748a2ab3-8b5f-4d0a-9e2d-af685089843a | 1999 | 13734 | 5059 | 3.529975e-04 | Capacity of multi-antenna Gaussian channels |
| 19 | fa0b4274-c58c-464c-9e29-dc87e62b414f | 1969 | 2318 | 633 | 3.433949e-04 | Formal languages and their relation to automata |
| 20 | d3e00e7e-1c64-4d7a-b2b2-1ad98ba4c706 | 1988 | 6589 | 6589 | 3.386236e-04 | Probabilistic Reasoning in Intelligent Systems: Networks of  |

## Interpretation of Ranking Differences

1. **`n_citation_source` vs `in_degree`:** `n_citation_source` reflects AMiner's external/raw count at snapshot time, whereas `in_degree` counts only verified internal edges (`edges/internal/`). Papers heavily cited by external venues or outside-dataset works can have high `n_citation_source` with lower `in_degree`.
2. **`in_degree` vs `pagerank`:** `in_degree` treats every citation equally, whereas `pagerank` assigns higher weight when cited by influential papers with focused reference lists (low `out_degree`), and naturally favors older foundational papers whose citations accumulate across paths. Neither metric is strictly 'better' without downstream task evaluation.
