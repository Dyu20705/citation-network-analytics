"""Streaming full-graph layout, HDR density rasterizer, and interactive Atlas builder.

Visualizes 100% of a built citation graph (e.g., AMiner DBLP-Citation-network V10:
3,079,007 papers and 25,166,994 directed edges, ~6.55 GB JSONL) without loading the
raw dataset into RAM. Uses chunked streaming I/O, disk-backed NumPy memmaps, exact
power-iteration PageRank, graph-propagated research domain clustering, multi-scale
force/Laplacian layout, Datashader-style HDR quadratic Bezier edge rasterization,
and a zero-dependency pure-Python PNG encoder + offline interactive HTML Atlas.

Strict citation direction convention: citing_paper_id -> cited_paper_id.
"""

from __future__ import annotations

import argparse
import binascii
import hashlib
import http.server
import json
import math
import re
import socketserver
import struct
import sys
import tempfile
import time
import zlib
from collections import Counter
from contextlib import contextmanager
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Any, Iterator

import numpy as np

from scripts.graph.explorer_index import PERIODS, period_index_for_year
from scripts.graph.run_manager import EXPECTED_REFERENCE_DIRECTION, PUBLISHABLE_STATUSES

DEFAULT_INPUT_DIR = Path("data/processed/aminer_dblp_v10/v2/v2")
DEFAULT_OUTPUT_DIR = Path("docs/visualizations/full-graph-atlas")
TEMPLATE_PATH = Path(__file__).resolve().parent / "static" / "full_graph_atlas.html"

EXPECTED_CANONICAL_STATUSES = {"SUCCESS", "SUCCESS_WITH_WARNINGS"}
EDGE_CHUNK_SIZE = 1_000_000
RASTER_CHUNK_SIZE = 500_000
DEFAULT_CANVAS_SIZE = 3072
MIN_YEAR_BUCKETS = 1936
MAX_YEAR_BUCKETS = 2020

# 11 active CS research domains + 1 residual (index 11).
# Colors are assigned dynamically in spectral order after inter-domain affinity ordering.
DOMAIN_SPECS: tuple[dict[str, Any], ...] = (
    {
        "id": "ai_ml",
        "name": "AI & Machine Learning",
        "short": "AI / ML",
        "venue_re": (
            r"artificial intelligence|machine learning|neural information|neural network|"
            r"pattern recognition|computational intelligence|evolutionary|genetic|"
            r"fuzzy|multi-agent|multiagent|autonomous agents|knowledge representation|"
            r"uncertainty in ai|learning theory|reinforcement|neurocomputing|expert systems|"
            r"\b(?:nips|neurips|icml|aaai|ijcai|iclr|ecai|ecml|jmlr|aistats|uai|gecco|esann|ijcnn|icann)\b"
        ),
        "title_re": (
            r"neural network|deep learning|machine learning|reinforcement learning|"
            r"support vector|\bsvm\b|bayesian|fuzzy|genetic algorithm|evolutionary|"
            r"decision tree|random forest|boosting|clustering|classification|"
            r"markov decision|multi-agent|pattern recognition|recommender|autoencoder|"
            r"perceptron|probabilistic|kernel method|feature selection|transfer learning|"
            r"active learning|semi-supervised|unsupervised|backpropagation|q-learning"
        ),
    },
    {
        "id": "cv_graphics",
        "name": "Computer Vision & Graphics",
        "short": "Vision / Graphics",
        "venue_re": (
            r"computer vision|image processing|computer graphics|visualization|"
            r"visual analytics|machine vision|medical image|multimedia|"
            r"virtual reality|augmented reality|geometric modeling|shape modeling|"
            r"pattern analysis|photogrammetry|computational photography|"
            r"\b(?:cvpr|iccv|eccv|siggraph|bmvc|wacv|icip|miccai|vis|infovis|eurographics|tog|tip|tpami|ijcv)\b"
        ),
        "title_re": (
            r"computer vision|image segmentation|object detection|object recognition|"
            r"face recognition|optical flow|stereo vision|3d reconstruction|rendering|"
            r"ray tracing|point cloud|mesh|texture synthesis|video tracking|motion estimation|"
            r"visual tracking|camera calibration|image restoration|super-resolution|"
            r"image compression|image retrieval|virtual reality|augmented reality|"
            r"animation|tomography|mri|ultrasound|medical image|microscopy|saliency|pose estimation"
        ),
    },
    {
        "id": "nlp_ir",
        "name": "NLP, Speech & Info. Retrieval",
        "short": "NLP / Speech / IR",
        "venue_re": (
            r"computational linguistics|natural language|speech communication|"
            r"language resources|information retrieval|text retrieval|spoken language|"
            r"empirical methods in natural|document engineering|digital libraries|"
            r"semantic web|lexical|translation|acoustics, speech|"
            r"\b(?:acl|emnlp|naacl|coling|eacl|sigir|trec|lrec|interspeech|ecir|conll|semeval)\b"
        ),
        "title_re": (
            r"natural language|speech recognition|machine translation|part-of-speech|"
            r"syntactic parsing|dependency parsing|named entity|sentiment analysis|"
            r"opinion mining|question answering|information retrieval|text classification|"
            r"text mining|topic model|word sense|semantic similarity|ontology|lexicon|"
            r"summarization|dialogue system|spoken|phoneme|acoustic model|search engine|"
            r"query expansion|document ranking|corpus|word embedding|coreference|anaphora"
        ),
    },
    {
        "id": "data_db",
        "name": "Databases & Data Mining",
        "short": "DB / Data Mining",
        "venue_re": (
            r"database|data mining|knowledge discovery|data engineering|very large data|"
            r"information systems|data management|enterprise information|data warehousing|"
            r"big data|data science|business intelligence|knowledge and data|"
            r"\b(?:sigmod|vldb|icde|kdd|icdm|sdm|cikm|wsdm|edbt|pods|tkde|tods|pakdd|pkdd|caise|iceis)\b"
        ),
        "title_re": (
            r"database|relational|sql|query optimization|query processing|data mining|"
            r"frequent itemset|association rule|data warehouse|\bolap\b|nosql|indexing|"
            r"b-tree|transaction processing|concurrency control|schema matching|"
            r"data integration|data cleaning|stream processing|anomaly detection|"
            r"outlier detection|graph mining|social mining|big data|mapreduce|hadoop|"
            r"spark|xml|rdf|sparql|knowledge graph|entity resolution|top-k query"
        ),
    },
    {
        "id": "systems_arch",
        "name": "Systems, Parallel & Architecture",
        "short": "Systems / Arch",
        "venue_re": (
            r"operating system|computer architecture|parallel|distributed|supercomputing|"
            r"high performance computing|cloud computing|cluster computing|grid computing|"
            r"real-time|embedded|vlsi|microarchitecture|dependable|fault-tolerant|"
            r"storage|usenix|design automation|integrated circuits|hardware|"
            r"\b(?:sosp|osdi|isca|micro|asplos|hpca|eurosys|sc|ppopp|ipdps|icpp|dac|iccad|rtss|emsoft|fpga|fast)\b"
        ),
        "title_re": (
            r"operating system|distributed system|parallel processing|multicore|multi-core|"
            r"cache coherence|memory hierarchy|virtual machine|hypervisor|virtualization|"
            r"cloud computing|file system|storage system|scheduler|scheduling|load balancing|"
            r"compiler|code optimization|garbage collection|kernel|linux|\bgpu\b|\bfpga\b|"
            r"embedded system|real-time system|\bvlsi\b|cmos|circuit|processor|pipeline|"
            r"fault tolerance|consensus|paxos|raft|high performance computing|supercomputer|power consumption"
        ),
    },
    {
        "id": "networking",
        "name": "Networking & Communications",
        "short": "Networking / Comm",
        "venue_re": (
            r"wireless|network|communications|mobile computing|telecommunications|"
            r"sensor network|internet|ad hoc|vehicular|optical network|broadband|"
            r"computer communications|protocol|pervasive computing|internet of things|"
            r"\b(?:sigcomm|infocom|mobicom|nsdi|mobisys|sensys|icc|globecom|wcnc|pimrc|vtc|ton|jsac|tcom|twc)\b"
        ),
        "title_re": (
            r"wireless|routing protocol|ad hoc|sensor network|\bmanet\b|\bvanet\b|\bwsn\b|"
            r"congestion control|\btcp\b|\budp\b|\bip\b|quality of service|\bqos\b|"
            r"cellular|\blte\b|\b5g\b|\b4g\b|wifi|wi-fi|bluetooth|antenna|\bmimo\b|"
            r"ofdm|spectrum|cognitive radio|channel estimation|packet|multicast|"
            r"peer-to-peer|\bp2p\b|software-defined networking|\bsdn\b|optical network|"
            r"internet of things|\biot\b|handover|handoff|base station|throughput|latency|bandwidth"
        ),
    },
    {
        "id": "security",
        "name": "Security & Cryptography",
        "short": "Security / Crypto",
        "venue_re": (
            r"security|cryptograph|privacy|forensics|information hiding|trust|"
            r"computer and communications security|network and distributed system security|"
            r"dependable and secure|cryptology|malware|intrusion|"
            r"\b(?:ccs|ndss|crypto|eurocrypt|asiacrypt|tcc|ches|esorics|acsac|raid|wisec|tifs|tdsc)\b"
        ),
        "title_re": (
            r"security|cryptography|cryptographic|encryption|decryption|cipher|\baes\b|\brsa\b|"
            r"elliptic curve|hash function|digital signature|public key|key exchange|"
            r"authentication|access control|privacy|anonymi|differential privacy|"
            r"malware|intrusion detection|botnet|phishing|vulnerability|buffer overflow|"
            r"firewall|steganography|watermarking|zero-knowledge|homomorphic|blockchain|"
            r"side-channel|attack|adversarial|forensic|trust management|secret sharing"
        ),
    },
    {
        "id": "se_pl",
        "name": "Software Eng. & Prog. Languages",
        "short": "SE / PL",
        "venue_re": (
            r"software engineering|programming language|object-oriented|formal methods|"
            r"software testing|software maintenance|requirements engineering|program|"
            r"software architecture|automated software|component-based|aspect-oriented|"
            r"model driven|functional programming|logic programming|"
            r"\b(?:icse|fse|esec|ase|issta|popl|pldi|oopsla|icfp|ecoop|tse|tosem|toplas|cav|tacas|seke)\b"
        ),
        "title_re": (
            r"software engineering|software architecture|software testing|unit test|"
            r"fault localization|debugging|refactoring|code clone|static analysis|"
            r"dynamic analysis|program verification|model checking|formal verification|"
            r"theorem proving|type system|type inference|programming language|"
            r"functional programming|object-oriented|requirements engineering|\buml\b|"
            r"model-driven|agile|open source|bug prediction|software maintenance|api usage|"
            r"symbolic execution|abstract interpretation|program synthesis|domain-specific language"
        ),
    },
    {
        "id": "theory_math",
        "name": "Theory, Algorithms & Discrete Math",
        "short": "Theory / Math",
        "venue_re": (
            r"theory of computing|foundations of computer science|discrete algorithm|"
            r"combinator|graph theory|automata|theoretical computer science|computational geometry|"
            r"mathematical|discrete mathematics|algorithmica|logic in computer science|"
            r"information theory|numerical|symbolic and algebraic|complexity|"
            r"\b(?:stoc|focs|soda|icalp|stacs|mfcs|esa|approx|random|lics|issac|socg|jacm|sicomp|tit|tcs)\b"
        ),
        "title_re": (
            r"algorithm|complexity|np-hard|np-complete|approximation|combinatorial|"
            r"graph coloring|spanning tree|shortest path|network flow|matching|"
            r"computational geometry|convex hull|voronoi|automata|turing machine|"
            r"formal language|petri net|temporal logic|modal logic|sat solver|"
            r"linear programming|integer programming|convex optimization|game theory|"
            r"nash equilibrium|mechanism design|coding theory|error-correcting|reed-solomon|"
            r"polynomial|matrix|eigenvalue|differential equation|finite element|theorem|conjecture|bound"
        ),
    },
    {
        "id": "hci_web",
        "name": "HCI, Web & Social Computing",
        "short": "HCI / Web / Social",
        "venue_re": (
            r"human-computer|human computer|human factors|user interface|computer supported|"
            r"world wide web|social computing|social network|hypertext|e-learning|"
            r"education|accessibility|ergonomics|ubiquitous|interactive|collaborative|"
            r"web engineering|electronic commerce|management information|"
            r"\b(?:chi|uist|cscw|ubicomp|www|icwsm|ht|recsys|iui|interact|nordichi|aied|its|sigcse)\b"
        ),
        "title_re": (
            r"human-computer|usability|user interface|user experience|interaction design|"
            r"collaborative|crowdsourcing|social network|social media|twitter|facebook|"
            r"wikipedia|blog|microblog|world wide web|web service|semantic web|e-commerce|"
            r"e-learning|intelligent tutoring|classroom|student|pedagog|accessibility|"
            r"gestural|touchscreen|eye tracking|haptic|wearable|smart home|ambient|"
            r"personalization|tagging|folksonomy|mashup|web application|mobile app"
        ),
    },
    {
        "id": "robotics_signal",
        "name": "Robotics, Control & Bio/Signal",
        "short": "Robotics / Signal / Bio",
        "venue_re": (
            r"robot|control|automation|signal processing|biomedical|bioinformatics|"
            r"computational biology|neuroscience|mechatronics|cybernetics|automatica|"
            r"acoustics|audio|biometrics|intelligent transportation|aerospace|"
            r"\b(?:icra|iros|rss|icassp|ismb|recomb|psb|cdc|acc|ecc|tro|tsp|tbme|ijrr|jfr)\b"
        ),
        "title_re": (
            r"robot|robotic|autonomous vehicle|navigation|\bslam\b|path planning|"
            r"kinematic|manipulator|humanoid|drone|uav|control system|pid control|"
            r"adaptive control|nonlinear control|stability|kalman filter|particle filter|"
            r"signal processing|wavelet|fourier|spectral|radar|sonar|audio|music|"
            r"bioinformatics|genomic|protein|dna|rna|gene expression|phylogenetic|"
            r"neuroscience|brain|\beeg\b|\bfmri\b|ecg|biomedical|prosthetic|wearable sensor"
        ),
    },
)

RESIDUAL_DOMAIN = {
    "id": "general_cs",
    "name": "General / Cross-Disciplinary CS",
    "short": "General CS",
}

# 11 vibrant, perceptually distinct cosmic colors ordered smoothly around the hue wheel
# plus slate-silver for the residual class.
SPECTRAL_RING_COLORS: tuple[tuple[int, int, int], ...] = (
    (255, 94, 108),   # Coral Crimson
    (255, 159, 67),   # Warm Amber
    (250, 211, 72),   # Solar Gold
    (112, 224, 118),  # Emerald
    (45, 212, 168),   # Mint Teal
    (34, 198, 232),   # Electric Cyan
    (74, 158, 255),   # Azure Blue
    (118, 128, 255),  # Periwinkle Indigo
    (168, 118, 255),  # Vivid Violet
    (228, 118, 248),  # Orchid Magenta
    (255, 118, 178),  # Rose Pink
)
RESIDUAL_COLOR: tuple[int, int, int] = (142, 160, 184)

# Ultra-fast O(words) bigram & unigram title lookup tables for 3M+ streaming classification
# (Venues still use cached regex via `venue_dom_cache`, which only runs ~15k times total).
TITLE_BIGRAMS: dict[str, int] = {
    # 0: AI & ML
    "artificial intelligence": 0, "machine learning": 0, "deep learning": 0,
    "neural network": 0, "neural networks": 0, "reinforcement learning": 0,
    "support vector": 0, "genetic algorithm": 0, "genetic algorithms": 0,
    "decision tree": 0, "decision trees": 0, "random forest": 0,
    "pattern recognition": 0, "markov decision": 0, "feature selection": 0,
    "transfer learning": 0, "active learning": 0, "kernel method": 0,
    "computational intelligence": 0, "knowledge representation": 0,
    "expert system": 0, "expert systems": 0, "multi agent": 0,
    # 1: CV & Graphics
    "computer vision": 1, "image segmentation": 1, "object detection": 1,
    "object recognition": 1, "face recognition": 1, "optical flow": 1,
    "stereo vision": 1, "3d reconstruction": 1, "ray tracing": 1,
    "point cloud": 1, "texture synthesis": 1, "video tracking": 1,
    "motion estimation": 1, "visual tracking": 1, "camera calibration": 1,
    "image restoration": 1, "image compression": 1, "image retrieval": 1,
    "virtual reality": 1, "augmented reality": 1, "medical image": 1,
    "medical imaging": 1, "pose estimation": 1, "computer graphics": 1,
    "image processing": 1, "super resolution": 1,
    # 2: NLP, Speech & IR
    "natural language": 2, "speech recognition": 2, "machine translation": 2,
    "syntactic parsing": 2, "dependency parsing": 2, "named entity": 2,
    "sentiment analysis": 2, "opinion mining": 2, "question answering": 2,
    "information retrieval": 2, "text classification": 2, "text mining": 2,
    "topic model": 2, "topic modeling": 2, "word sense": 2,
    "semantic similarity": 2, "dialogue system": 2, "acoustic model": 2,
    "search engine": 2, "query expansion": 2, "document ranking": 2,
    "word embedding": 2, "spoken language": 2, "computational linguistics": 2,
    # 3: Databases & Data Mining
    "query optimization": 3, "query processing": 3, "data mining": 3,
    "frequent itemset": 3, "association rule": 3, "data warehouse": 3,
    "transaction processing": 3, "concurrency control": 3, "schema matching": 3,
    "data integration": 3, "data cleaning": 3, "stream processing": 3,
    "anomaly detection": 3, "outlier detection": 3, "graph mining": 3,
    "big data": 3, "knowledge graph": 3, "entity resolution": 3,
    "information system": 3, "information systems": 3, "relational database": 3,
    "data management": 3, "knowledge discovery": 3,
    # 4: Systems, Parallel & Arch
    "operating system": 4, "operating systems": 4, "distributed system": 4,
    "distributed systems": 4, "parallel processing": 4, "cache coherence": 4,
    "memory hierarchy": 4, "virtual machine": 4, "cloud computing": 4,
    "file system": 4, "storage system": 4, "load balancing": 4,
    "code optimization": 4, "garbage collection": 4, "embedded system": 4,
    "embedded systems": 4, "real time": 4, "fault tolerance": 4,
    "high performance": 4, "power consumption": 4, "computer architecture": 4,
    "grid computing": 4, "cluster computing": 4, "multi core": 4,
    # 5: Networking & Comm
    "routing protocol": 5, "ad hoc": 5, "sensor network": 5,
    "sensor networks": 5, "congestion control": 5, "wireless network": 5,
    "wireless networks": 5, "mobile computing": 5, "cognitive radio": 5,
    "channel estimation": 5, "optical network": 5, "optical networks": 5,
    "base station": 5, "software defined": 5, "peer to": 5,
    "quality of": 5, "internet of": 5, "mobile network": 5,
    # 6: Security & Crypto
    "elliptic curve": 6, "hash function": 6, "digital signature": 6,
    "public key": 6, "key exchange": 6, "access control": 6,
    "differential privacy": 6, "intrusion detection": 6, "buffer overflow": 6,
    "zero knowledge": 6, "side channel": 6, "trust management": 6,
    "secret sharing": 6, "network security": 6, "information security": 6,
    # 7: SE & PL
    "software engineering": 7, "software architecture": 7, "software testing": 7,
    "unit test": 7, "fault localization": 7, "code clone": 7,
    "static analysis": 7, "dynamic analysis": 7, "program verification": 7,
    "model checking": 7, "formal verification": 7, "theorem proving": 7,
    "type system": 7, "type inference": 7, "programming language": 7,
    "programming languages": 7, "functional programming": 7, "object oriented": 7,
    "requirements engineering": 7, "model driven": 7, "open source": 7,
    "bug prediction": 7, "software maintenance": 7, "symbolic execution": 7,
    "abstract interpretation": 7, "program synthesis": 7,
    # 8: Theory & Math
    "np hard": 8, "np complete": 8, "graph coloring": 8,
    "spanning tree": 8, "shortest path": 8, "network flow": 8,
    "computational geometry": 8, "convex hull": 8, "turing machine": 8,
    "formal language": 8, "petri net": 8, "petri nets": 8,
    "temporal logic": 8, "modal logic": 8, "sat solver": 8,
    "linear programming": 8, "integer programming": 8, "convex optimization": 8,
    "game theory": 8, "nash equilibrium": 8, "mechanism design": 8,
    "coding theory": 8, "differential equation": 8, "finite element": 8,
    "graph theory": 8, "discrete mathematics": 8,
    # 9: HCI, Web & Social
    "human computer": 9, "user interface": 9, "user experience": 9,
    "interaction design": 9, "social network": 9, "social networks": 9,
    "social media": 9, "world wide": 9, "web service": 9,
    "web services": 9, "semantic web": 9, "intelligent tutoring": 9,
    "eye tracking": 9, "smart home": 9, "web application": 9,
    "mobile app": 9, "digital library": 9, "digital libraries": 9,
    # 10: Robotics, Control & Signal/Bio
    "autonomous vehicle": 10, "path planning": 10, "control system": 10,
    "control systems": 10, "pid control": 10, "adaptive control": 10,
    "nonlinear control": 10, "kalman filter": 10, "particle filter": 10,
    "signal processing": 10, "gene expression": 10, "computational biology": 10,
    "wearable sensor": 10, "mobile robot": 10, "mobile robots": 10,
}

TITLE_UNIGRAMS: dict[str, int] = {
    # 0: AI & ML
    "neural": 0, "svm": 0, "bayesian": 0, "fuzzy": 0, "evolutionary": 0,
    "boosting": 0, "clustering": 0, "classification": 0, "recommender": 0,
    "autoencoder": 0, "perceptron": 0, "probabilistic": 0, "unsupervised": 0,
    "backpropagation": 0, "classifier": 0, "classifiers": 0, "reinforcement": 0,
    "multiagent": 0, "neurocomputing": 0,
    # 1: CV & Graphics
    "image": 1, "images": 1, "video": 1, "videos": 1, "rendering": 1,
    "mesh": 1, "meshes": 1, "segmentation": 1, "animation": 1, "tomography": 1,
    "mri": 1, "ultrasound": 1, "microscopy": 1, "saliency": 1, "stereo": 1,
    "photogrammetry": 1, "graphics": 1, "visualization": 1, "visual": 1,
    "camera": 1, "texture": 1,
    # 2: NLP, Speech & IR
    "speech": 2, "linguistics": 2, "translation": 2, "parsing": 2,
    "sentiment": 2, "ontology": 2, "ontologies": 2, "lexicon": 2, "lexical": 2,
    "summarization": 2, "phoneme": 2, "spoken": 2, "corpus": 2, "corpora": 2,
    "coreference": 2, "anaphora": 2, "retrieval": 2, "semantic": 2, "semantics": 2,
    # 3: DB & Data Mining
    "database": 3, "databases": 3, "sql": 3, "olap": 3, "nosql": 3,
    "indexing": 3, "mapreduce": 3, "hadoop": 3, "spark": 3, "xml": 3,
    "rdf": 3, "sparql": 3, "query": 3, "queries": 3, "mining": 3, "relational": 3,
    # 4: Systems & Arch
    "multicore": 4, "hypervisor": 4, "virtualization": 4, "compiler": 4,
    "compilers": 4, "kernel": 4, "linux": 4, "gpu": 4, "gpus": 4, "fpga": 4,
    "vlsi": 4, "cmos": 4, "processor": 4, "processors": 4, "cache": 4,
    "scheduling": 4, "scheduler": 4, "paxos": 4, "supercomputer": 4,
    "distributed": 4, "parallel": 4, "cloud": 4, "embedded": 4, "circuit": 4, "circuits": 4,
    # 5: Networking & Comm
    "wireless": 5, "manet": 5, "vanet": 5, "wsn": 5, "tcp": 5, "udp": 5,
    "qos": 5, "cellular": 5, "lte": 5, "5g": 5, "4g": 5, "wifi": 5,
    "bluetooth": 5, "antenna": 5, "mimo": 5, "ofdm": 5, "spectrum": 5,
    "packet": 5, "packets": 5, "multicast": 5, "p2p": 5, "sdn": 5, "iot": 5,
    "routing": 5, "handover": 5, "handoff": 5, "bandwidth": 5, "throughput": 5,
    "network": 5, "networks": 5, "protocol": 5, "protocols": 5,
    # 6: Security & Crypto
    "security": 6, "cryptography": 6, "cryptographic": 6, "encryption": 6,
    "decryption": 6, "cipher": 6, "ciphers": 6, "aes": 6, "rsa": 6,
    "authentication": 6, "privacy": 6, "malware": 6, "botnet": 6, "phishing": 6,
    "vulnerability": 6, "firewall": 6, "steganography": 6, "watermarking": 6,
    "homomorphic": 6, "blockchain": 6, "adversarial": 6, "forensic": 6,
    "forensics": 6, "intrusion": 6, "attack": 6, "attacks": 6,
    # 7: SE & PL
    "software": 7, "debugging": 7, "refactoring": 7, "uml": 7, "agile": 7,
    "testing": 7, "verification": 7, "programming": 7, "program": 7, "programs": 7,
    # 8: Theory & Math
    "algorithm": 8, "algorithms": 8, "complexity": 8, "approximation": 8,
    "combinatorial": 8, "combinatorics": 8, "voronoi": 8, "automata": 8,
    "polynomial": 8, "polynomials": 8, "eigenvalue": 8, "eigenvalues": 8,
    "theorem": 8, "conjecture": 8, "optimization": 8, "graph": 8, "graphs": 8,
    "matrix": 8, "matrices": 8, "algebra": 8, "algebraic": 8, "logic": 8,
    # 9: HCI, Web & Social
    "usability": 9, "crowdsourcing": 9, "twitter": 9, "facebook": 9,
    "wikipedia": 9, "microblog": 9, "classroom": 9, "student": 9, "students": 9,
    "accessibility": 9, "touchscreen": 9, "haptic": 9, "wearable": 9,
    "personalization": 9, "folksonomy": 9, "mashup": 9, "collaborative": 9,
    "ubiquitous": 9, "web": 9, "multimedia": 9, "interactive": 9, "interface": 9,
    # 10: Robotics, Control & Signal/Bio
    "robot": 10, "robots": 10, "robotic": 10, "robotics": 10, "slam": 10,
    "kinematic": 10, "kinematics": 10, "manipulator": 10, "humanoid": 10,
    "drone": 10, "uav": 10, "wavelet": 10, "wavelets": 10, "fourier": 10,
    "radar": 10, "sonar": 10, "audio": 10, "music": 10, "bioinformatics": 10,
    "genomic": 10, "genomics": 10, "protein": 10, "proteins": 10, "dna": 10,
    "rna": 10, "phylogenetic": 10, "neuroscience": 10, "brain": 10, "eeg": 10,
    "fmri": 10, "ecg": 10, "biomedical": 10, "prosthetic": 10, "control": 10,
    "signal": 10, "signals": 10, "filter": 10, "filtering": 10,
}

_PUNCT_STRIP = ".,:;!?()[]{}\"'`/"
_COMBINED_VENUE_RE = re.compile(
    "|".join(f"({spec['venue_re']})" for spec in DOMAIN_SPECS),
    re.IGNORECASE,
)


def rgb_to_hex(rgb: tuple[int, int, int]) -> str:
    return f"#{rgb[0]:02x}{rgb[1]:02x}{rgb[2]:02x}"


def _paper_id_to_key16(paper_id: str) -> bytes:
    """Encode any paper_id string deterministically into 16 bytes (lossless for UUIDs)."""
    if len(paper_id) == 36 and paper_id[8] == "-" and paper_id[13] == "-" and paper_id[18] == "-" and paper_id[23] == "-":
        try:
            return bytes.fromhex(paper_id.replace("-", ""))
        except ValueError:
            pass
    return hashlib.blake2b(paper_id.encode("utf-8"), digest_size=16).digest()


def classify_venue_domain(venue: str | None) -> int:
    """Return domain index (0..10) from venue string, or 11 if unmatched."""
    if venue:
        m = _COMBINED_VENUE_RE.search(venue)
        if m is not None and m.lastindex is not None:
            return m.lastindex - 1
    return len(DOMAIN_SPECS)


def classify_title_domain(title: str | None) -> int:
    """O(words) bigram + unigram domain classification for millions of paper titles."""
    if not title:
        return len(DOMAIN_SPECS)
    raw_words = title.lower().replace("-", " ").split()
    words = [w.strip(_PUNCT_STRIP) for w in raw_words]
    n = len(words)
    for i in range(n - 1):
        dom = TITLE_BIGRAMS.get(f"{words[i]} {words[i + 1]}")
        if dom is not None:
            return dom
    for w in words:
        dom = TITLE_UNIGRAMS.get(w)
        if dom is not None:
            return dom
    return len(DOMAIN_SPECS)


def classify_paper_domain(venue: str | None, title: str | None) -> int:
    """Assign initial research domain index (0..10) or 11 (unassigned) from venue & title."""
    dom = classify_venue_domain(venue)
    if dom < len(DOMAIN_SPECS):
        return dom
    return classify_title_domain(title)


def venue_bucket_hash(venue: str | None) -> int:
    if not venue:
        return 0
    return int.from_bytes(hashlib.blake2b(venue.encode("utf-8"), digest_size=2).digest(), "little")


@dataclass(frozen=True)
class GraphInputSpec:
    kind: str  # "canonical_v1" or "spark_run"
    root_dir: Path
    manifest_path: Path
    manifest: dict[str, Any]
    node_files: tuple[Path, ...]
    edge_files: tuple[Path, ...]
    expected_nodes: int
    expected_edges: int
    total_input_bytes: int
    run_label: str


def resolve_graph_input(input_dir: Path) -> GraphInputSpec:
    """Validate and resolve either a Stage A canonical directory or a Stage B Spark run directory."""
    root = input_dir.resolve()
    if not root.exists():
        raise FileNotFoundError(f"Input directory not found: {root}")

    spark_manifest = root / "manifest" / "graph_manifest.json"
    canonical_manifest = root / "manifest.json"

    if spark_manifest.is_file():
        manifest = json.loads(spark_manifest.read_text(encoding="utf-8"))
        status = manifest.get("validation_status")
        if status not in PUBLISHABLE_STATUSES:
            raise ValueError(f"Spark graph run is not publishable: validation_status={status!r}")
        if manifest.get("reference_direction_convention") != EXPECTED_REFERENCE_DIRECTION:
            raise ValueError(
                f"Unexpected reference_direction_convention: {manifest.get('reference_direction_convention')!r}"
            )
        node_files = tuple(sorted((root / "nodes").glob("part-*.json")))
        edge_files = tuple(sorted((root / "edges" / "internal").glob("part-*.json")))
        if not node_files or not edge_files:
            raise FileNotFoundError(f"Missing part-*.json files under {root}")
        counts = manifest["counts"]
        expected_nodes = int(counts["node_count"])
        expected_edges = int(counts["published_edge_count"])
        total_bytes = sum(p.stat().st_size for p in node_files) + sum(p.stat().st_size for p in edge_files)
        return GraphInputSpec(
            kind="spark_run",
            root_dir=root,
            manifest_path=spark_manifest,
            manifest=manifest,
            node_files=node_files,
            edge_files=edge_files,
            expected_nodes=expected_nodes,
            expected_edges=expected_edges,
            total_input_bytes=total_bytes,
            run_label=str(manifest.get("run_id") or root.name),
        )

    if canonical_manifest.is_file():
        manifest = json.loads(canonical_manifest.read_text(encoding="utf-8"))
        status = manifest.get("processing_status")
        if status not in EXPECTED_CANONICAL_STATUSES:
            raise ValueError(f"Canonical handoff is not publishable: processing_status={status!r}")
        if manifest.get("reference_direction_status") != "RESOLVED":
            raise ValueError(f"Unresolved reference direction: {manifest.get('reference_direction_status')!r}")
        if manifest.get("reference_direction_convention") != EXPECTED_REFERENCE_DIRECTION:
            raise ValueError(
                f"Unexpected reference_direction_convention: {manifest.get('reference_direction_convention')!r}"
            )
        nodes_path = root / "papers_clean.jsonl"
        edges_path = root / "citation_edges_internal.jsonl"
        if not nodes_path.is_file() or not edges_path.is_file():
            raise FileNotFoundError(f"Missing papers_clean.jsonl or citation_edges_internal.jsonl in {root}")
        counts_by_file = {
            entry["filename"]: int(entry["record_count"])
            for entry in manifest.get("output_files", [])
            if isinstance(entry, dict) and "filename" in entry
        }
        expected_nodes = counts_by_file.get("papers_clean.jsonl", -1)
        expected_edges = counts_by_file.get("citation_edges_internal.jsonl", -1)
        if expected_nodes < 0 or expected_edges < 0:
            raise ValueError("Canonical manifest missing expected record counts")
        total_bytes = nodes_path.stat().st_size + edges_path.stat().st_size
        dataset_name = manifest.get("dataset_name", "AMiner-DBLP")
        dataset_version = manifest.get("dataset_version", "V10")
        return GraphInputSpec(
            kind="canonical_v1",
            root_dir=root,
            manifest_path=canonical_manifest,
            manifest=manifest,
            node_files=(nodes_path,),
            edge_files=(edges_path,),
            expected_nodes=expected_nodes,
            expected_edges=expected_edges,
            total_input_bytes=total_bytes,
            run_label=f"{dataset_name}-{dataset_version}",
        )

    raise FileNotFoundError(
        f"No manifest.json or manifest/graph_manifest.json found in {root}"
    )


def write_png_rgb(path: Path, image_rgb: np.ndarray) -> None:
    """Write a (H, W, 3) uint8 RGB NumPy array to a valid PNG file using only stdlib zlib/struct."""
    if image_rgb.ndim != 3 or image_rgb.shape[2] != 3 or image_rgb.dtype != np.uint8:
        raise ValueError("image_rgb must have shape (H, W, 3) and dtype uint8")
    height, width, _ = image_rgb.shape
    raw_rows = np.empty((height, width * 3 + 1), dtype=np.uint8)
    raw_rows[:, 0] = 0  # PNG filter type 0 (None)
    raw_rows[:, 1:] = image_rgb.reshape(height, width * 3)
    compressed = zlib.compress(raw_rows.tobytes(), level=4)

    def chunk(chunk_type: bytes, data: bytes) -> bytes:
        crc = zlib.crc32(chunk_type)
        crc = zlib.crc32(data, crc) & 0xFFFFFFFF
        return struct.pack(">I", len(data)) + chunk_type + data + struct.pack(">I", crc)

    ihdr = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    png_bytes = (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", ihdr)
        + chunk(b"IDAT", compressed)
        + chunk(b"IEND", b"")
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(png_bytes)


def _iter_edge_chunks(
    edge_files: tuple[Path, ...],
    chunk_size: int = EDGE_CHUNK_SIZE,
) -> Iterator[tuple[np.ndarray, np.ndarray]]:
    """Stream directed edges (citing_paper_id -> cited_paper_id) as chunks of 16-byte binary keys."""
    src_uuid_chunks: list[bytes] = []
    dst_uuid_chunks: list[bytes] = []
    src_generic: list[bytes] = []
    dst_generic: list[bytes] = []
    fast_mode = True
    count = 0

    def flush() -> tuple[np.ndarray, np.ndarray]:
        nonlocal src_uuid_chunks, dst_uuid_chunks, src_generic, dst_generic, count
        if fast_mode:
            src_raw = binascii.unhexlify(b"".join(src_uuid_chunks))
            dst_raw = binascii.unhexlify(b"".join(dst_uuid_chunks))
            src_arr = np.frombuffer(src_raw, dtype="S16").copy()
            dst_arr = np.frombuffer(dst_raw, dtype="S16").copy()
            src_uuid_chunks = []
            dst_uuid_chunks = []
        else:
            src_arr = np.frombuffer(b"".join(src_generic), dtype="S16").copy()
            dst_arr = np.frombuffer(b"".join(dst_generic), dtype="S16").copy()
            src_generic = []
            dst_generic = []
        count = 0
        return src_arr, dst_arr

    prefix = b'{"citing_paper_id": "'
    middle = b'", "cited_paper_id": "'

    for edge_file in edge_files:
        with edge_file.open("rb") as fh:
            for line in fh:
                if not line.strip():
                    continue
                if (
                    fast_mode
                    and len(line) in (116, 117)
                    and line.startswith(prefix)
                    and line[57:78] == middle
                    and line[29] == 45
                    and line[34] == 45
                    and line[39] == 45
                    and line[44] == 45
                    and line[86] == 45
                    and line[91] == 45
                    and line[96] == 45
                    and line[101] == 45
                ):
                    src_uuid_chunks.append(
                        line[21:29] + line[30:34] + line[35:39] + line[40:44] + line[45:57]
                    )
                    dst_uuid_chunks.append(
                        line[78:86] + line[87:91] + line[92:96] + line[97:101] + line[102:114]
                    )
                    count += 1
                else:
                    if fast_mode and count > 0:
                        # Convert already buffered UUID hex strings into generic bytes before switching mode.
                        src_raw = binascii.unhexlify(b"".join(src_uuid_chunks))
                        dst_raw = binascii.unhexlify(b"".join(dst_uuid_chunks))
                        src_generic = [src_raw]
                        dst_generic = [dst_raw]
                        src_uuid_chunks = []
                        dst_uuid_chunks = []
                    fast_mode = False
                    row = json.loads(line)
                    src_id = row.get("citing_paper_id")
                    dst_id = row.get("cited_paper_id")
                    if not isinstance(src_id, str) or not src_id or not isinstance(dst_id, str) or not dst_id:
                        raise ValueError("Encountered null/empty edge endpoint")
                    src_generic.append(_paper_id_to_key16(src_id))
                    dst_generic.append(_paper_id_to_key16(dst_id))
                    count += 1

                if count >= chunk_size:
                    yield flush()

    if count > 0:
        yield flush()


def compute_exact_pagerank(
    n_nodes: int,
    edges_src: np.ndarray,
    edges_dst: np.ndarray,
    out_deg: np.ndarray,
    *,
    damping: float = 0.85,
    max_iter: int = 40,
    tol: float = 1e-6,
    chunk_size: int = 2_000_000,
) -> tuple[np.ndarray, int, float, bool]:
    """Compute full-graph PageRank in vectorized chunks over disk-backed edge memmaps."""
    if n_nodes == 0:
        return np.zeros(0, dtype=np.float64), 0, 0.0, True

    pr = np.full(n_nodes, 1.0 / n_nodes, dtype=np.float64)
    dangling_mask = out_deg == 0
    inv_out = np.zeros(n_nodes, dtype=np.float64)
    nonzero = out_deg > 0
    inv_out[nonzero] = 1.0 / out_deg[nonzero]
    base_teleport = (1.0 - damping) / n_nodes
    n_edges = len(edges_src)

    l1_diff = 1.0
    converged = False
    iters = 0
    for it in range(1, max_iter + 1):
        iters = it
        dangling_mass = float(pr[dangling_mask].sum())
        contrib = pr * inv_out
        new_pr = np.full(n_nodes, base_teleport + damping * dangling_mass / n_nodes, dtype=np.float64)

        for start in range(0, n_edges, chunk_size):
            end = min(start + chunk_size, n_edges)
            s_chunk = edges_src[start:end]
            d_chunk = edges_dst[start:end]
            acc = np.bincount(d_chunk, weights=contrib[s_chunk], minlength=n_nodes)
            new_pr += damping * acc

        # Normalize minor floating-point drift so sum(pr) == 1.0 exactly.
        total = float(new_pr.sum())
        if total > 0.0:
            new_pr /= total

        l1_diff = float(np.abs(new_pr - pr).sum())
        pr = new_pr
        if l1_diff < tol:
            converged = True
            break

    return pr, iters, l1_diff, converged


def propagate_domains(
    domain: np.ndarray,
    edges_src: np.ndarray,
    edges_dst: np.ndarray,
    in_deg: np.ndarray,
    out_deg: np.ndarray,
    *,
    iterations: int = 4,
    chunk_size: int = 2_000_000,
) -> np.ndarray:
    """Propagate research domain labels across directed citation edges to unassigned papers."""
    n_nodes = len(domain)
    num_active = len(DOMAIN_SPECS)
    labels = domain.copy()
    unassigned = labels == num_active
    if not np.any(unassigned) or len(edges_src) == 0:
        return labels

    node_weight = (1.0 / np.sqrt(1.0 + (in_deg.astype(np.float32) + out_deg.astype(np.float32)))).astype(np.float32)

    for _ in range(iterations):
        unassigned = labels == num_active
        if not np.any(unassigned):
            break
        best_score = np.zeros(n_nodes, dtype=np.float32)
        best_dom = np.full(n_nodes, num_active, dtype=np.uint8)

        # Accumulate votes per domain one class at a time to keep peak RAM tiny (~12 MB per pass).
        for dom_idx in range(num_active):
            is_dom = labels == dom_idx
            if not np.any(is_dom):
                continue
            votes = np.zeros(n_nodes, dtype=np.float32)
            for start in range(0, len(edges_src), chunk_size):
                end = min(start + chunk_size, len(edges_src))
                s_c = edges_src[start:end]
                d_c = edges_dst[start:end]
                # Cited paper votes for citing paper (weight 1.0)
                m_dst = is_dom[d_c]
                if np.any(m_dst):
                    votes += np.bincount(s_c[m_dst], weights=node_weight[d_c[m_dst]], minlength=n_nodes)
                # Citing paper votes for cited paper (weight 0.8)
                m_src = is_dom[s_c]
                if np.any(m_src):
                    votes += 0.8 * np.bincount(d_c[m_src], weights=node_weight[s_c[m_src]], minlength=n_nodes)
            better = unassigned & (votes > best_score)
            best_score[better] = votes[better]
            best_dom[better] = dom_idx

        updated = unassigned & (best_dom < num_active)
        if not np.any(updated):
            break
        labels[updated] = best_dom[updated]

    return labels


def spectral_order_domains(domain_matrix: np.ndarray) -> list[int]:
    """Order the 11 active domains around a circle using spectral affinity of cross-citations."""
    k = len(DOMAIN_SPECS)
    sub = domain_matrix[:k, :k].astype(np.float64)
    sym = sub + sub.T
    np.fill_diagonal(sym, 0.0)
    deg = sym.sum(axis=1)
    if float(deg.sum()) <= 0.0:
        return list(range(k))
    inv_sqrt = np.where(deg > 0, 1.0 / np.sqrt(np.where(deg > 0, deg, 1.0)), 0.0)
    norm_adj = sym * inv_sqrt[:, None] * inv_sqrt[None, :]
    laplacian = np.eye(k) - norm_adj
    eigvals, eigvecs = np.linalg.eigh(laplacian)
    if k < 3:
        return list(range(k))
    v2 = eigvecs[:, 1]
    v3 = eigvecs[:, 2]
    angles = np.arctan2(v3, v2)
    return [int(i) for i in np.argsort(angles)]


def compute_constellation_layout(
    domain: np.ndarray,
    domain_order: list[int],
    years: np.ndarray,
    venue_hash: np.ndarray,
    in_deg: np.ndarray,
    out_deg: np.ndarray,
    edges_src: np.ndarray,
    edges_dst: np.ndarray,
    *,
    relax_iters: int = 7,
    chunk_size: int = 2_000_000,
) -> tuple[np.ndarray, np.ndarray, dict[int, tuple[float, float]]]:
    """Compute organic multi-scale Force/Laplacian 2D coordinates for 100% of nodes."""
    n_nodes = len(domain)
    num_active = len(DOMAIN_SPECS)
    rank_of_domain = {dom_id: rank for rank, dom_id in enumerate(domain_order)}

    # Position the 11 active domain anchors around a proportional-arc ring so larger
    # domains get slightly wider angular territory without overlapping.
    dom_counts = np.bincount(domain, minlength=num_active + 1)[:num_active].astype(np.float64)
    weights = np.power(np.maximum(dom_counts, 1.0), 0.35)
    weights = weights / weights.sum()

    anchor_angles = np.zeros(num_active + 1, dtype=np.float64)
    cur_angle = -math.pi / 2.0
    for dom_id in domain_order:
        span = 2.0 * math.pi * float(weights[dom_id])
        anchor_angles[dom_id] = cur_angle + 0.5 * span
        cur_angle += span
    anchor_angles[num_active] = 0.0

    macro_radius = 0.55
    anchor_x = np.cos(anchor_angles) * macro_radius
    anchor_y = np.sin(anchor_angles) * macro_radius
    anchor_x[num_active] = 0.0
    anchor_y[num_active] = 0.0

    # Deterministic per-node pseudo-random values (zero RNG state dependency)
    idx_arr = np.arange(n_nodes, dtype=np.uint64)
    h1 = ((idx_arr * np.uint64(2654435761)) ^ (idx_arr >> np.uint64(13))) & np.uint64(0xFFFF)
    h2 = ((idx_arr * np.uint64(2246822519)) ^ (idx_arr >> np.uint64(16))) & np.uint64(0xFFFF)
    u1 = h1.astype(np.float32) / 65536.0
    u2 = h2.astype(np.float32) / 65536.0

    # Sub-cluster offsets by venue hash (golden angle spiral inside each domain)
    golden = np.float32(2.39996323)
    v_idx = (venue_hash.astype(np.float32) % 64.0) + 1.0
    v_ang = v_idx * golden + anchor_angles[domain].astype(np.float32)
    v_rad = np.float32(0.17) * np.sqrt(v_idx / 64.0)
    has_venue = venue_hash > 0

    # Local radial spread scaled inversely by citation hubness (hubs sit nearer bright cores)
    hub_factor = np.float32(1.0) / (np.float32(1.0) + np.float32(0.42) * np.log1p(in_deg.astype(np.float32)))
    local_ang = u1 * np.float32(2.0 * math.pi)
    local_rad = np.float32(0.12) * np.sqrt(u2) * hub_factor

    seed_x = anchor_x[domain].astype(np.float32) + np.where(has_venue, np.cos(v_ang) * v_rad, 0.0) + np.cos(local_ang) * local_rad
    seed_y = anchor_y[domain].astype(np.float32) + np.where(has_venue, np.sin(v_ang) * v_rad, 0.0) + np.sin(local_ang) * local_rad

    # Connected vs isolated mask
    total_deg = in_deg + out_deg
    connected = total_deg > 0

    x = seed_x.copy()
    y = seed_y.copy()

    # Iterative edge-attraction Laplacian relaxation across ALL directed edges.
    # Cited nodes exert slightly stronger pull so citation neighborhoods form crisp filaments,
    # while cross-domain citing papers migrate naturally into luminous bridges between domains.
    if len(edges_src) > 0 and np.any(connected):
        for it in range(relax_iters):
            sum_x = np.zeros(n_nodes, dtype=np.float64)
            sum_y = np.zeros(n_nodes, dtype=np.float64)
            sum_w = np.zeros(n_nodes, dtype=np.float64)

            for start in range(0, len(edges_src), chunk_size):
                end = min(start + chunk_size, len(edges_src))
                s_c = edges_src[start:end]
                d_c = edges_dst[start:end]
                # Citing paper pulled toward cited paper (w=1.2)
                sum_x += 1.2 * np.bincount(s_c, weights=x[d_c], minlength=n_nodes)
                sum_y += 1.2 * np.bincount(s_c, weights=y[d_c], minlength=n_nodes)
                sum_w += 1.2 * np.bincount(s_c, minlength=n_nodes)
                # Cited paper gently pulled toward citing paper (w=0.7)
                sum_x += 0.7 * np.bincount(d_c, weights=x[s_c], minlength=n_nodes)
                sum_y += 0.7 * np.bincount(d_c, weights=y[s_c], minlength=n_nodes)
                sum_w += 0.7 * np.bincount(d_c, minlength=n_nodes)

            has_nbr = sum_w > 0.0
            mean_x = np.where(has_nbr, sum_x / np.maximum(sum_w, 1e-9), x)
            mean_y = np.where(has_nbr, sum_y / np.maximum(sum_w, 1e-9), y)

            # High-degree anchors stay slightly steadier; lower-degree papers follow bridges smoothly.
            tether = np.where(domain < num_active, 0.28, 0.08).astype(np.float32)
            alpha = np.float32(0.72) * (1.0 - tether)
            x = np.where(has_nbr, (1.0 - alpha) * seed_x + alpha * mean_x.astype(np.float32), x)
            y = np.where(has_nbr, (1.0 - alpha) * seed_y + alpha * mean_y.astype(np.float32), y)

            # Re-expand slightly on intermediate steps to prevent global collapse toward origin
            if it in (2, 5) and np.any(connected):
                cx = float(x[connected].mean())
                cy = float(y[connected].mean())
                x[connected] -= cx
                y[connected] -= cy
                r_p98 = float(np.percentile(np.hypot(x[connected], y[connected]), 98.5))
                if r_p98 > 1e-6:
                    scale = 0.80 / r_p98
                    x[connected] *= scale
                    y[connected] *= scale

    # Normalize connected component neatly into radius <= 0.84
    if np.any(connected):
        cx = float(x[connected].mean())
        cy = float(y[connected].mean())
        x[connected] -= cx
        y[connected] -= cy
        radii = np.hypot(x[connected], y[connected])
        r_p995 = float(np.percentile(radii, 99.5))
        if r_p995 > 1e-6:
            scale = 0.82 / r_p995
            x[connected] *= scale
            y[connected] *= scale
        # Soft radial clamp for extreme outliers into [0, 0.865]
        radii2 = np.hypot(x[connected], y[connected])
        over = radii2 > 0.865
        if np.any(over):
            conn_idx = np.flatnonzero(connected)[over]
            factor = 0.865 / radii2[over]
            x[conn_idx] *= factor
            y[conn_idx] *= factor

    # Place isolated nodes (in_deg == 0 & out_deg == 0) in a clean outer cosmic halo [0.915, 0.965]
    isolated = ~connected
    if np.any(isolated):
        iso_dom = domain[isolated]
        iso_base_ang = np.where(
            iso_dom < num_active,
            anchor_angles[iso_dom],
            u1[isolated] * (2.0 * math.pi) - math.pi,
        )
        iso_ang = iso_base_ang + (u1[isolated] - 0.5) * 0.42
        valid_yr = np.clip(years[isolated].astype(np.float32), 1950.0, 2018.0)
        yr_norm = (valid_yr - 1950.0) / 68.0
        iso_rad = 0.915 + 0.045 * (0.55 * yr_norm + 0.45 * u2[isolated])
        x[isolated] = (np.cos(iso_ang) * iso_rad).astype(np.float32)
        y[isolated] = (np.sin(iso_ang) * iso_rad).astype(np.float32)

    # Compute final empirical domain centroids on connected nodes for clean label placement
    domain_centroids: dict[int, tuple[float, float]] = {}
    for dom_id in range(num_active + 1):
        mask = connected & (domain == dom_id)
        if np.any(mask):
            domain_centroids[dom_id] = (float(np.median(x[mask])), float(np.median(y[mask])))
        else:
            domain_centroids[dom_id] = (float(anchor_x[dom_id]), float(anchor_y[dom_id]))

    return x, y, domain_centroids


def compute_temporal_galaxy_layout(
    const_x: np.ndarray,
    const_y: np.ndarray,
    years: np.ndarray,
    in_deg: np.ndarray,
) -> tuple[np.ndarray, np.ndarray, list[dict[str, Any]]]:
    """Compute Chronological Radial Citation Galaxy (1936 core -> 2018 outer frontier)."""
    n_nodes = len(years)
    angles = np.arctan2(const_y, const_x)

    # Build monotonic smooth radius mapping blending calendar progression with paper-volume CDF
    # so early decades (1936-1989) form a legible core and dense 2000-2018 rings have rich depth.
    valid_mask = years > 0
    if not np.any(valid_mask):
        return const_x.copy(), const_y.copy(), []

    y_min = int(years[valid_mask].min())
    y_max = int(years[valid_mask].max())
    span = max(y_max - y_min, 1)

    yr_counts = np.zeros(span + 1, dtype=np.float64)
    np.add.at(yr_counts, years[valid_mask] - y_min, 1.0)
    cdf = np.cumsum(yr_counts) / max(float(yr_counts.sum()), 1.0)
    lin = np.linspace(0.0, 1.0, span + 1, dtype=np.float64)
    # 55% quantile spacing + 45% linear time progression -> smooth concentric eras
    blended = 0.55 * np.power(cdf, 0.72) + 0.45 * np.power(lin, 1.35)
    blended = (blended - blended[0]) / max(float(blended[-1] - blended[0]), 1e-9)
    radius_by_offset = (0.08 + 0.85 * blended).astype(np.float32)

    idx_arr = np.arange(n_nodes, dtype=np.uint64)
    jitter_u = (((idx_arr * np.uint64(1103515245) + np.uint64(12345)) >> np.uint64(16)) & np.uint64(0xFFFF)).astype(np.float32) / 65536.0
    ang_jitter = (jitter_u - 0.5) * np.float32(0.025)

    radii = np.full(n_nodes, np.float32(0.955), dtype=np.float32)
    offsets = np.clip(years[valid_mask] - y_min, 0, span)
    # High-impact seminal papers pulled microscopically inward for luminous focal structure
    rad_jitter = (jitter_u[valid_mask] - 0.5) * np.float32(0.011)
    radii[valid_mask] = np.clip(radius_by_offset[offsets] + rad_jitter, 0.04, 0.945)

    tx = (np.cos(angles + ang_jitter) * radii).astype(np.float32)
    ty = (np.sin(angles + ang_jitter) * radii).astype(np.float32)

    guide_years = [yr for yr in (1970, 1980, 1990, 1995, 2000, 2005, 2010, 2015, y_max) if y_min <= yr <= y_max]
    # Deduplicate preserving order
    guide_years = list(dict.fromkeys(guide_years))
    year_rings = [
        {"year": int(yr), "radius": round(float(radius_by_offset[yr - y_min]), 4)}
        for yr in guide_years
    ]
    return tx, ty, year_rings


def _tone_map_hdr(
    r_acc: np.ndarray,
    g_acc: np.ndarray,
    b_acc: np.ndarray,
    d_acc: np.ndarray,
    *,
    width: int,
    percentile: float = 99.65,
    gain: float = 6.5,
    gamma: float = 0.86,
    hot_boost: float = 0.24,
) -> np.ndarray:
    """Convert float32 HDR RGB+density buffers into a vivid uint8 (W, W, 3) image."""
    nz = d_acc > 0.0
    if not np.any(nz):
        return np.zeros((width, width, 3), dtype=np.uint8)

    d_ref = float(np.percentile(d_acc[nz], percentile))
    if d_ref <= 1e-12:
        d_ref = float(d_acc[nz].max())

    # Logarithmic HDR compression
    norm_d = np.log1p(d_acc * (gain / max(d_ref, 1e-9))) / math.log1p(gain)
    intensity = np.clip(norm_d, 0.0, 1.0)
    intensity = np.power(intensity, gamma)

    # Chromaticity (average color per pixel)
    inv_d = np.where(nz, 1.0 / np.maximum(d_acc, 1e-9), 0.0)
    cr = r_acc * inv_d
    cg = g_acc * inv_d
    cb = b_acc * inv_d

    # Subtle incandescent white-hot core when pixel density is in the extreme top tail
    hot = np.clip((norm_d - 0.72) / 0.28, 0.0, 1.0) ** 1.6 * hot_boost

    out = np.empty((width * width, 3), dtype=np.uint8)
    out[:, 0] = np.clip((cr * intensity + hot) * 255.0, 0.0, 255.0).astype(np.uint8)
    out[:, 1] = np.clip((cg * intensity + hot) * 255.0, 0.0, 255.0).astype(np.uint8)
    out[:, 2] = np.clip((cb * intensity + hot) * 255.0, 0.0, 255.0).astype(np.uint8)
    return out.reshape((width, width, 3))


def rasterize_edges_hdr(
    x: np.ndarray,
    y: np.ndarray,
    domain: np.ndarray,
    domain_colors: np.ndarray,
    edges_src: np.ndarray,
    edges_dst: np.ndarray,
    *,
    width: int = DEFAULT_CANVAS_SIZE,
    curve_mode: str = "constellation",
    chunk_size: int = RASTER_CHUNK_SIZE,
) -> np.ndarray:
    """Rasterize 100% of directed edges via adaptive quadratic Bezier splatting."""
    n_pixels = width * width
    r_acc = np.zeros(n_pixels, dtype=np.float32)
    g_acc = np.zeros(n_pixels, dtype=np.float32)
    b_acc = np.zeros(n_pixels, dtype=np.float32)
    d_acc = np.zeros(n_pixels, dtype=np.float32)

    half = np.float32(width * 0.5)
    scale = np.float32(width * 0.48)
    px_all = half + x * scale
    py_all = half + y * scale

    col_r = domain_colors[:, 0].astype(np.float32) / 255.0
    col_g = domain_colors[:, 1].astype(np.float32) / 255.0
    col_b = domain_colors[:, 2].astype(np.float32) / 255.0

    # Adaptive step buckets prevent dashed artifacts on long cross-community arcs
    buckets = (
        (0.0, 28.0, 8),
        (28.0, 110.0, 20),
        (110.0, 360.0, 42),
        (360.0, 1e9, 76),
    )

    n_edges = len(edges_src)
    for start in range(0, n_edges, chunk_size):
        end = min(start + chunk_size, n_edges)
        s_c = edges_src[start:end]
        d_c = edges_dst[start:end]

        x0 = px_all[s_c]
        y0 = py_all[s_c]
        x1 = px_all[d_c]
        y1 = py_all[d_c]

        dx = x1 - x0
        dy = y1 - y0
        dist = np.hypot(dx, dy)

        if curve_mode == "temporal":
            # Gentle clockwise inward swirl emphasizes historical citation flow
            mx = 0.5 * (x0 + x1)
            my = 0.5 * (y0 + y1)
            cx = mx * 0.88 + half * 0.12 - dy * 0.14
            cy = my * 0.88 + half * 0.12 + dx * 0.14
        else:
            # Gentle bundling pull toward canvas center + subtle orthogonal bend
            mx = 0.5 * (x0 + x1)
            my = 0.5 * (y0 + y1)
            cx = mx * 0.84 + half * 0.16 - dy * 0.08
            cy = my * 0.84 + half * 0.16 + dx * 0.08

        sd = domain[s_c]
        dd = domain[d_c]
        # Blend source & target domain color (60% citing, 40% cited) for fast, crisp filament coloring
        er = 0.58 * col_r[sd] + 0.42 * col_r[dd]
        eg = 0.58 * col_g[sd] + 0.42 * col_g[dd]
        eb = 0.58 * col_b[sd] + 0.42 * col_b[dd]
        # Distance normalization balances dense local filaments and long cross-community bridges
        ew = np.float32(1.0) / (np.float32(1.0) + np.float32(0.012) * dist)

        for lo, hi, steps in buckets:
            mask = (dist >= lo) & (dist < hi)
            if not np.any(mask):
                continue
            bx0 = x0[mask][:, None]
            by0 = y0[mask][:, None]
            bcx = cx[mask][:, None]
            bcy = cy[mask][:, None]
            bx1 = x1[mask][:, None]
            by1 = y1[mask][:, None]

            t = np.linspace(0.05, 0.95, steps, dtype=np.float32)[None, :]
            u = np.float32(1.0) - t
            uu = u * u
            ut2 = np.float32(2.0) * u * t
            tt = t * t

            qx = np.clip((uu * bx0 + ut2 * bcx + tt * bx1).astype(np.int32), 0, width - 1)
            qy = np.clip((uu * by0 + ut2 * bcy + tt * by1).astype(np.int32), 0, width - 1)
            flat = (qy * width + qx).ravel()

            bw = np.repeat(ew[mask], steps)
            br = np.repeat(er[mask] * ew[mask], steps)
            bg = np.repeat(eg[mask] * ew[mask], steps)
            bb = np.repeat(eb[mask] * ew[mask], steps)

            d_acc += np.bincount(flat, weights=bw, minlength=n_pixels).astype(np.float32)
            r_acc += np.bincount(flat, weights=br, minlength=n_pixels).astype(np.float32)
            g_acc += np.bincount(flat, weights=bg, minlength=n_pixels).astype(np.float32)
            b_acc += np.bincount(flat, weights=bb, minlength=n_pixels).astype(np.float32)

    return _tone_map_hdr(
        r_acc, g_acc, b_acc, d_acc,
        width=width,
        percentile=99.6,
        gain=8.0,
        gamma=0.84,
        hot_boost=0.22,
    )


def rasterize_nodes_hdr(
    x: np.ndarray,
    y: np.ndarray,
    domain: np.ndarray,
    domain_colors: np.ndarray,
    in_deg: np.ndarray,
    pagerank: np.ndarray,
    *,
    width: int = DEFAULT_CANVAS_SIZE,
) -> np.ndarray:
    """Rasterize 100% of nodes into a crisp starfield + subtle Gaussian star glow for top hubs."""
    n_pixels = width * width
    half = np.float32(width * 0.5)
    scale = np.float32(width * 0.48)
    px = np.clip((half + x * scale).astype(np.int32), 0, width - 1)
    py = np.clip((half + y * scale).astype(np.int32), 0, width - 1)
    flat = py * width + px

    col_r = domain_colors[:, 0].astype(np.float32) / 255.0
    col_g = domain_colors[:, 1].astype(np.float32) / 255.0
    col_b = domain_colors[:, 2].astype(np.float32) / 255.0

    weights = (np.float32(1.0) + np.float32(0.45) * np.log1p(in_deg.astype(np.float32))).astype(np.float32)
    d_acc = np.bincount(flat, weights=weights, minlength=n_pixels).astype(np.float32)
    r_acc = np.bincount(flat, weights=col_r[domain] * weights, minlength=n_pixels).astype(np.float32)
    g_acc = np.bincount(flat, weights=col_g[domain] * weights, minlength=n_pixels).astype(np.float32)
    b_acc = np.bincount(flat, weights=col_b[domain] * weights, minlength=n_pixels).astype(np.float32)

    img = _tone_map_hdr(
        r_acc, g_acc, b_acc, d_acc,
        width=width,
        percentile=99.7,
        gain=5.5,
        gamma=0.80,
        hot_boost=0.30,
    ).astype(np.float32)

    # Add luminous star halos for the top 1,200 most influential hubs
    n_nodes = len(x)
    top_k = min(1200, n_nodes)
    if top_k > 0:
        score = pagerank / max(float(pagerank.max()), 1e-12) + np.log1p(in_deg) / max(float(np.log1p(in_deg.max())), 1.0)
        top_idx = np.argpartition(score, -top_k)[-top_k:]
        top_idx = top_idx[np.argsort(score[top_idx])]
        max_in = max(float(in_deg.max()), 1.0)
        for rank_i, node_i in enumerate(top_idx):
            cx = int(px[node_i])
            cy = int(py[node_i])
            importance = 0.35 + 0.65 * (math.log1p(float(in_deg[node_i])) / math.log1p(max_in))
            rad = 4 if rank_i < top_k - 180 else (6 if rank_i < top_k - 40 else 9)
            y0, y1 = max(0, cy - rad), min(width, cy + rad + 1)
            x0, x1 = max(0, cx - rad), min(width, cx + rad + 1)
            yy, xx = np.ogrid[y0 - cy : y1 - cy, x0 - cx : x1 - cx]
            dist2 = (xx * xx + yy * yy).astype(np.float32)
            sigma2 = (rad * 0.42) ** 2
            halo = np.exp(-dist2 / max(sigma2, 1.0)) * (135.0 * importance)
            core = np.exp(-dist2 / max(sigma2 * 0.22, 0.5)) * (155.0 * importance)
            rgb = domain_colors[domain[node_i]].astype(np.float32) / 255.0
            img[y0:y1, x0:x1, 0] += halo * rgb[0] + core
            img[y0:y1, x0:x1, 1] += halo * rgb[1] + core
            img[y0:y1, x0:x1, 2] += halo * rgb[2] + core

    return np.clip(img, 0.0, 255.0).astype(np.uint8)


def composite_full_image(edges_img: np.ndarray, nodes_img: np.ndarray) -> np.ndarray:
    """Screen-blend Edges HDR + Nodes Starfield over deep cosmic obsidian (#050814)."""
    bg = np.array([5.0, 8.0, 20.0], dtype=np.float32) / 255.0
    e = edges_img.astype(np.float32) / 255.0
    n = nodes_img.astype(np.float32) / 255.0
    # Optical screen blend preserves vivid filament color while making stars pop brightly
    comp = 1.0 - (1.0 - bg) * (1.0 - 0.92 * e) * (1.0 - 0.95 * n)
    return np.clip(comp * 255.0, 0.0, 255.0).astype(np.uint8)


def build_degree_ccdf(degrees: np.ndarray) -> list[dict[str, Any]]:
    """Build exact log-spaced complementary cumulative distribution (CCDF) points."""
    n = len(degrees)
    if n == 0:
        return []
    max_d = int(degrees.max())
    if max_d == 0:
        return [{"k": 0, "count_ge": n, "pct_ge": 100.0}]

    thresholds = sorted(
        {0, 1, 2, 3, 4, 5, 7, 10, 15, 20, 30, 50, 75, 100, 150, 200, 300, 500, 750,
         1000, 1500, 2000, 3000, 5000, 7500, 10000, 15000, 25000, 40000, max_d}
    )
    thresholds = [t for t in thresholds if t <= max_d]
    points = []
    for k in thresholds:
        c = int(np.count_nonzero(degrees >= k))
        if c > 0:
            points.append({"k": int(k), "count_ge": c, "pct_ge": round(100.0 * c / n, 6)})
    return points


@contextmanager
def _edge_memmap_pair(edge_count: int) -> Iterator[tuple[np.memmap, np.memmap]]:
    """Allocate temporary disk-backed edge memmaps and close mmap handles cleanly on Windows."""
    with tempfile.TemporaryDirectory(prefix="cna_full_viz_") as tmp_str:
        tmp_dir = Path(tmp_str)
        src = np.memmap(tmp_dir / "edges_src.u32", dtype=np.uint32, mode="w+", shape=(max(edge_count, 1),))
        dst = np.memmap(tmp_dir / "edges_dst.u32", dtype=np.uint32, mode="w+", shape=(max(edge_count, 1),))
        try:
            yield src, dst
        finally:
            for arr in (src, dst):
                mm = getattr(arr, "_mmap", None)
                if mm is not None:
                    mm.close()


def build_full_graph_visualization(
    input_dir: Path,
    output_dir: Path,
    *,
    canvas_size: int = DEFAULT_CANVAS_SIZE,
    pagerank_iters: int = 40,
    relax_iters: int = 7,
    top_hubs_limit: int = 700,
    verbose: bool = True,
) -> dict[str, Any]:
    """Run the complete streaming full-graph visualization pipeline and write all assets."""
    t_start = time.perf_counter()

    def log(msg: str) -> None:
        if verbose:
            elapsed = time.perf_counter() - t_start
            print(f"[{elapsed:6.1f}s] {msg}", flush=True)

    spec = resolve_graph_input(input_dir)
    n_expected = spec.expected_nodes
    e_expected = spec.expected_edges
    log(
        f"Validated {spec.kind} ({spec.run_label}): "
        f"{n_expected:,} nodes, {e_expected:,} edges ({spec.total_input_bytes / 1e9:.2f} GB)"
    )

    # ------------------------------------------------------------------
    # Pass 1: Stream all nodes (papers_clean.jsonl / nodes/part-*.json)
    # ------------------------------------------------------------------
    log("Pass 1/6: Streaming all nodes to build compact index & initial domain taxonomy...")
    keys_buf = bytearray(n_expected * 16)
    years = np.full(n_expected, -1, dtype=np.int16)
    n_cit = np.full(n_expected, -1, dtype=np.int32)
    domain = np.full(n_expected, len(DOMAIN_SPECS), dtype=np.uint8)
    venue_hash = np.zeros(n_expected, dtype=np.uint16)

    venue_counters: list[Counter[str]] = [Counter() for _ in range(len(DOMAIN_SPECS) + 1)]
    venue_dom_cache: dict[str, int] = {}
    venue_hash_cache: dict[str, int] = {}
    num_active_domains = len(DOMAIN_SPECS)
    year_counts = Counter()
    period_paper_counts = [0] * len(PERIODS)

    node_idx = 0
    for node_file in spec.node_files:
        with node_file.open("rb") as fh:
            for line in fh:
                if not line.strip():
                    continue
                row = json.loads(line)
                pid = row.get("paper_id")
                if not isinstance(pid, str) or not pid:
                    raise ValueError("Encountered missing or non-string paper_id")
                if node_idx >= n_expected:
                    raise ValueError(
                        f"Actual node count exceeds manifest expected_nodes ({n_expected})"
                    )
                key16 = _paper_id_to_key16(pid)
                pos = node_idx * 16
                keys_buf[pos : pos + 16] = key16

                yr = row.get("year")
                if isinstance(yr, int):
                    years[node_idx] = yr
                    year_counts[yr] += 1
                    period_paper_counts[period_index_for_year(yr)] += 1
                else:
                    period_paper_counts[period_index_for_year(None)] += 1

                nc = row.get("n_citation_source")
                if isinstance(nc, int):
                    n_cit[node_idx] = nc

                venue_raw = row.get("venue")
                venue_str = venue_raw.strip().lower() if isinstance(venue_raw, str) else ""
                if venue_str:
                    dom_idx = venue_dom_cache.get(venue_str)
                    if dom_idx is None:
                        dom_idx = classify_venue_domain(venue_str)
                        venue_dom_cache[venue_str] = dom_idx
                    vhash = venue_hash_cache.get(venue_str)
                    if vhash is None:
                        vhash = venue_bucket_hash(venue_str)
                        venue_hash_cache[venue_str] = vhash
                    venue_hash[node_idx] = vhash
                else:
                    dom_idx = num_active_domains

                if dom_idx == num_active_domains:
                    title_raw = row.get("title")
                    if isinstance(title_raw, str) and title_raw:
                        dom_idx = classify_title_domain(title_raw)

                domain[node_idx] = dom_idx
                if venue_str and (len(venue_counters[dom_idx]) < 20000 or venue_str in venue_counters[dom_idx]):
                    venue_counters[dom_idx][venue_str] += 1

                node_idx += 1
                if verbose and node_idx % 500_000 == 0:
                    log(f"  ...streamed {node_idx:,} / {n_expected:,} nodes")

    if node_idx != n_expected:
        raise ValueError(f"Node count mismatch: read {node_idx:,}, manifest expects {n_expected:,}")

    # Build O(log N) lookup table (61 MB total for 3.08M nodes)
    keys_arr = np.frombuffer(keys_buf, dtype="S16")
    order = np.argsort(keys_arr, kind="quicksort")
    sorted_keys = keys_arr[order].copy()
    orig_idx = order.astype(np.uint32)
    del order, keys_arr, keys_buf
    if n_expected > 1 and bool(np.any(sorted_keys[1:] == sorted_keys[:-1])):
        raise ValueError("Duplicate paper_id detected in node dataset")

    valid_years = years[years > 0]
    y_min = int(valid_years.min()) if len(valid_years) > 0 else 1936
    y_max = int(valid_years.max()) if len(valid_years) > 0 else 2018
    year_span = max(y_max - y_min + 1, 1)
    log(
        f"Pass 1 complete: {n_expected:,} unique nodes indexed "
        f"(years {y_min}..{y_max}, initially classified {int(np.count_nonzero(domain < len(DOMAIN_SPECS))):,})"
    )

    # ------------------------------------------------------------------
    # Pass 2: Stream all edges into disk-backed memmap & reconcile counts
    # ------------------------------------------------------------------
    output_dir.mkdir(parents=True, exist_ok=True)
    with _edge_memmap_pair(e_expected) as (edges_src, edges_dst):
        in_deg = np.zeros(n_expected, dtype=np.int32)
        out_deg = np.zeros(n_expected, dtype=np.int32)
        year_matrix = np.zeros((year_span, year_span), dtype=np.int64)
        period_matrix = np.zeros((len(PERIODS), len(PERIODS)), dtype=np.int64)

        # Vectorized mapping identical to scripts/graph/explorer_index.py
        node_period = np.full(n_expected, len(PERIODS) - 1, dtype=np.uint8)
        valid_y_mask = years > 0
        if np.any(valid_y_mask):
            p_bins = np.searchsorted(
                np.array([1969, 1979, 1989, 1994, 1999, 2004, 2009, 2014, 2019], dtype=np.int16),
                years[valid_y_mask],
                side="left",
            ).astype(np.uint8)
            node_period[valid_y_mask] = p_bins

        log("Pass 2/6: Streaming all directed edges (citing -> cited) & verifying integrity...")
        edge_offset = 0
        for src_keys, dst_keys in _iter_edge_chunks(spec.edge_files):
            m = len(src_keys)
            if edge_offset + m > e_expected:
                raise ValueError(
                    f"Actual edge count exceeds manifest expected_edges ({e_expected:,})"
                )
            src_pos = np.searchsorted(sorted_keys, src_keys)
            dst_pos = np.searchsorted(sorted_keys, dst_keys)

            if np.any(src_pos >= n_expected) or np.any(sorted_keys[src_pos] != src_keys):
                raise ValueError("Dangling citing_paper_id detected outside node dataset")
            if np.any(dst_pos >= n_expected) or np.any(sorted_keys[dst_pos] != dst_keys):
                raise ValueError("Dangling cited_paper_id detected outside node dataset")

            s_idx = orig_idx[src_pos]
            d_idx = orig_idx[dst_pos]
            if np.any(s_idx == d_idx):
                raise ValueError("Self-loop detected in edge dataset")

            edges_src[edge_offset : edge_offset + m] = s_idx
            edges_dst[edge_offset : edge_offset + m] = d_idx
            edge_offset += m

            out_deg += np.bincount(s_idx, minlength=n_expected).astype(np.int32)
            in_deg += np.bincount(d_idx, minlength=n_expected).astype(np.int32)

            # Period-to-period flow matrix
            pf_flat = node_period[s_idx].astype(np.int32) * len(PERIODS) + node_period[d_idx].astype(np.int32)
            period_matrix += np.bincount(pf_flat, minlength=len(PERIODS) ** 2).reshape(len(PERIODS), len(PERIODS))

            # Year-by-year citation matrix
            sy = years[s_idx]
            dy = years[d_idx]
            both_y = (sy > 0) & (dy > 0)
            if np.any(both_y):
                yf_flat = (sy[both_y].astype(np.int32) - y_min) * year_span + (dy[both_y].astype(np.int32) - y_min)
                year_matrix += np.bincount(yf_flat, minlength=year_span * year_span).reshape(year_span, year_span)

            if verbose and edge_offset % 5_000_000 == 0:
                log(f"  ...streamed {edge_offset:,} / {e_expected:,} edges")

        if edge_offset != e_expected:
            raise ValueError(f"Edge count mismatch: read {edge_offset:,}, manifest expects {e_expected:,}")
        if int(in_deg.sum()) != e_expected or int(out_deg.sum()) != e_expected:
            raise ValueError("Degree sum reconciliation failed against edge count")

        # Free lookup arrays before graph computation
        del sorted_keys, orig_idx

        edges_src_view = edges_src[:e_expected]
        edges_dst_view = edges_dst[:e_expected]
        isolated_count = int(np.count_nonzero((in_deg == 0) & (out_deg == 0)))
        dangling_out_count = int(np.count_nonzero(out_deg == 0))
        log(
            f"Pass 2 complete: {e_expected:,} edges verified "
            f"(isolated={isolated_count:,}, dangling_out={dangling_out_count:,})"
        )

        # ------------------------------------------------------------------
        # Pass 3: Exact PageRank, Domain Propagation & Dual Full-Graph Layouts
        # ------------------------------------------------------------------
        log("Pass 3/6: Computing exact PageRank, graph-propagated domains & dual 2D layouts...")
        pagerank, pr_iters, pr_l1, pr_converged = compute_exact_pagerank(
            n_expected, edges_src_view, edges_dst_view, out_deg, max_iter=pagerank_iters
        )
        log(
            f"  PageRank done: {pr_iters} iters, L1={pr_l1:.3e}, "
            f"converged={pr_converged}, sum={float(pagerank.sum()):.8f}"
        )

        domain = propagate_domains(domain, edges_src_view, edges_dst_view, in_deg, out_deg)
        classified_after = int(np.count_nonzero(domain < len(DOMAIN_SPECS)))
        log(f"  Domain propagation done: {classified_after:,} / {n_expected:,} nodes assigned to 11 CS domains")

        # Exact 12x12 Domain-to-Domain directed citation matrix
        num_domains = len(DOMAIN_SPECS) + 1
        domain_matrix = np.zeros((num_domains, num_domains), dtype=np.int64)
        for start in range(0, e_expected, 2_000_000):
            end = min(start + 2_000_000, e_expected)
            df_flat = domain[edges_src_view[start:end]].astype(np.int32) * num_domains + domain[edges_dst_view[start:end]].astype(np.int32)
            domain_matrix += np.bincount(df_flat, minlength=num_domains * num_domains).reshape(num_domains, num_domains)

        if int(domain_matrix.sum()) != e_expected:
            raise ValueError("Domain citation matrix reconciliation failed")

        # Spectrally order the 11 active domains so strongly citing fields sit adjacent
        domain_order = spectral_order_domains(domain_matrix)
        domain_colors = np.zeros((num_domains, 3), dtype=np.uint8)
        for ring_pos, dom_id in enumerate(domain_order):
            domain_colors[dom_id] = SPECTRAL_RING_COLORS[ring_pos % len(SPECTRAL_RING_COLORS)]
        domain_colors[len(DOMAIN_SPECS)] = RESIDUAL_COLOR

        const_x, const_y, domain_centroids = compute_constellation_layout(
            domain,
            domain_order,
            years,
            venue_hash,
            in_deg,
            out_deg,
            edges_src_view,
            edges_dst_view,
            relax_iters=relax_iters,
        )
        temp_x, temp_y, year_rings = compute_temporal_galaxy_layout(
            const_x, const_y, years, in_deg
        )
        log("  Dual full-graph layouts computed for 100% of nodes.")

        # ------------------------------------------------------------------
        # Pass 4: HDR Density Rasterization (3072x3072 PNGs)
        # ------------------------------------------------------------------
        log(f"Pass 4/6: Rasterizing 100% of {e_expected:,} edges & {n_expected:,} nodes at {canvas_size}x{canvas_size}...")
        c_edges_img = rasterize_edges_hdr(
            const_x, const_y, domain, domain_colors, edges_src_view, edges_dst_view,
            width=canvas_size, curve_mode="constellation",
        )
        c_nodes_img = rasterize_nodes_hdr(
            const_x, const_y, domain, domain_colors, in_deg, pagerank, width=canvas_size,
        )
        c_full_img = composite_full_image(c_edges_img, c_nodes_img)
        write_png_rgb(output_dir / "constellation_edges.png", c_edges_img)
        write_png_rgb(output_dir / "constellation_nodes.png", c_nodes_img)
        write_png_rgb(output_dir / "constellation_full.png", c_full_img)
        del c_edges_img, c_nodes_img, c_full_img
        log("  Saved constellation_full.png, constellation_edges.png, constellation_nodes.png")

        t_edges_img = rasterize_edges_hdr(
            temp_x, temp_y, domain, domain_colors, edges_src_view, edges_dst_view,
            width=canvas_size, curve_mode="temporal",
        )
        t_nodes_img = rasterize_nodes_hdr(
            temp_x, temp_y, domain, domain_colors, in_deg, pagerank, width=canvas_size,
        )
        t_full_img = composite_full_image(t_edges_img, t_nodes_img)
        write_png_rgb(output_dir / "temporal_galaxy_edges.png", t_edges_img)
        write_png_rgb(output_dir / "temporal_galaxy_nodes.png", t_nodes_img)
        write_png_rgb(output_dir / "temporal_galaxy_full.png", t_full_img)
        del t_edges_img, t_nodes_img, t_full_img
        log("  Saved temporal_galaxy_full.png, temporal_galaxy_edges.png, temporal_galaxy_nodes.png")

        # ------------------------------------------------------------------
        # Pass 5: Select Top Landmark Hubs & Extract Exact Metadata + Backbone
        # ------------------------------------------------------------------
        log("Pass 5/6: Extracting exact metadata & induced directed backbone for top landmark hubs...")
        hub_set: set[int] = set()
        if n_expected > 0:
            k_global = min(max(top_hubs_limit // 2, 100), n_expected)
            hub_set.update(int(i) for i in np.argpartition(pagerank, -k_global)[-k_global:])
            hub_set.update(int(i) for i in np.argpartition(in_deg, -k_global)[-k_global:])
            # Guarantee domain representation (top 25 per domain by PageRank)
            for dom_id in range(num_domains):
                dom_mask = np.flatnonzero(domain == dom_id)
                if len(dom_mask) > 0:
                    k_dom = min(25, len(dom_mask))
                    top_local = dom_mask[np.argpartition(pagerank[dom_mask], -k_dom)[-k_dom:]]
                    hub_set.update(int(i) for i in top_local)

        # Cap total hubs cleanly while preserving highest PageRank + in_degree leaders
        hub_list = sorted(
            hub_set,
            key=lambda i: (float(pagerank[i]), int(in_deg[i])),
            reverse=True,
        )[:top_hubs_limit]
        hub_idx_map = {node_i: pos for pos, node_i in enumerate(hub_list)}

        # Extract induced directed edges among selected hubs from memmap
        hub_mask = np.zeros(n_expected, dtype=bool)
        if hub_list:
            hub_mask[hub_list] = True
        backbone_edges: list[list[int]] = []
        for start in range(0, e_expected, 2_000_000):
            end = min(start + 2_000_000, e_expected)
            s_c = edges_src_view[start:end]
            d_c = edges_dst_view[start:end]
            both_hub = hub_mask[s_c] & hub_mask[d_c]
            if np.any(both_hub):
                for s_i, d_i in zip(s_c[both_hub].tolist(), d_c[both_hub].tolist()):
                    backbone_edges.append([hub_idx_map[s_i], hub_idx_map[d_i]])

        # Light second streaming scan of nodes to capture full title/authors/venue for selected hubs only
        hub_meta: dict[int, dict[str, Any]] = {}
        cur_i = 0
        remaining = len(hub_idx_map)
        for node_file in spec.node_files:
            if remaining <= 0:
                break
            with node_file.open("rb") as fh:
                for line in fh:
                    if not line.strip():
                        continue
                    if cur_i in hub_idx_map:
                        row = json.loads(line)
                        authors = row.get("authors")
                        if not isinstance(authors, list):
                            authors = []
                        hub_meta[cur_i] = {
                            "paper_id": row["paper_id"],
                            "title": (row.get("title") or "").strip(),
                            "authors": [str(a) for a in authors[:5]],
                            "author_count": len(authors),
                            "venue": (row.get("venue") or "").strip(),
                        }
                        remaining -= 1
                        if remaining <= 0:
                            break
                    cur_i += 1

        # Build compact hub records ordered by global PageRank
        hubs_payload: list[dict[str, Any]] = []
        for pos, node_i in enumerate(hub_list):
            m = hub_meta[node_i]
            hubs_payload.append({
                "idx": pos,
                "paper_id": m["paper_id"],
                "title": m["title"],
                "authors": m["authors"],
                "author_count": m["author_count"],
                "venue": m["venue"],
                "year": int(years[node_i]) if years[node_i] > 0 else None,
                "domain": int(domain[node_i]),
                "in_degree": int(in_deg[node_i]),
                "out_degree": int(out_deg[node_i]),
                "n_citation_source": int(n_cit[node_i]) if n_cit[node_i] >= 0 else None,
                "pagerank": float(pagerank[node_i]),
                "cx": round(float(const_x[node_i]), 5),
                "cy": round(float(const_y[node_i]), 5),
                "tx": round(float(temp_x[node_i]), 5),
                "ty": round(float(temp_y[node_i]), 5),
            })

        # Release slice views before context manager closes memmap handles on Windows
        del edges_src_view, edges_dst_view

    # ------------------------------------------------------------------
    # Pass 6: Assemble Full-Graph Summary Payload & Interactive HTML Atlas
    # ------------------------------------------------------------------
    log("Pass 6/6: Writing full-graph analytics JSON/JS & interactive HTML Atlas...")
    domain_node_counts = np.bincount(domain, minlength=num_domains)
    domains_payload: list[dict[str, Any]] = []
    for dom_id in range(num_domains):
        spec_entry = DOMAIN_SPECS[dom_id] if dom_id < len(DOMAIN_SPECS) else RESIDUAL_DOMAIN
        dom_mask = domain == dom_id
        dom_in = int(domain_matrix[:, dom_id].sum())
        dom_out = int(domain_matrix[dom_id, :].sum())
        dom_internal = int(domain_matrix[dom_id, dom_id])
        cx_c, cy_c = domain_centroids[dom_id]
        top_venues = [
            {"venue": v, "count": int(c)}
            for v, c in venue_counters[dom_id].most_common(6)
        ]
        domains_payload.append({
            "id": dom_id,
            "slug": spec_entry["id"],
            "name": spec_entry["name"],
            "short": spec_entry["short"],
            "color": rgb_to_hex(tuple(int(v) for v in domain_colors[dom_id])),
            "ring_order": domain_order.index(dom_id) if dom_id in domain_order else len(domain_order),
            "node_count": int(domain_node_counts[dom_id]),
            "pct_nodes": round(100.0 * int(domain_node_counts[dom_id]) / max(n_expected, 1), 2),
            "outgoing_edges": dom_out,
            "incoming_edges": dom_in,
            "internal_edges": dom_internal,
            "cohesion_pct": round(100.0 * dom_internal / max(dom_out, 1), 1),
            "connected_count": int(np.count_nonzero(dom_mask & ((in_deg + out_deg) > 0))),
            "cx": round(cx_c, 4),
            "cy": round(cy_c, 4),
            "top_venues": top_venues,
        })

    # Annual timeline (1936..y_max) with paper volume + outgoing & incoming citations
    timeline_years = list(range(y_min, y_max + 1))
    annual_outgoing = year_matrix.sum(axis=1).tolist()
    annual_incoming = year_matrix.sum(axis=0).tolist()
    yearly_timeline = [
        {
            "year": yr,
            "papers": int(year_counts.get(yr, 0)),
            "outgoing_citations": int(annual_outgoing[i]),
            "incoming_citations": int(annual_incoming[i]),
        }
        for i, yr in enumerate(timeline_years)
    ]

    # Yearly domain growth (for top active years 1970..y_max)
    growth_years = [yr for yr in timeline_years if yr >= max(1970, y_min)]
    domain_year_counts: dict[str, list[int]] = {}
    for dom_id in range(num_domains):
        d_years = years[(domain == dom_id) & (years >= (growth_years[0] if growth_years else y_min))]
        if len(d_years) > 0 and growth_years:
            c_arr = np.bincount(d_years - growth_years[0], minlength=len(growth_years))[: len(growth_years)]
            domain_year_counts[str(dom_id)] = [int(v) for v in c_arr]
        else:
            domain_year_counts[str(dom_id)] = [0] * len(growth_years)

    # Compact sparse-or-dense year citation heatmap (focusing on 1960..y_max for crisp resolution)
    hm_start = max(y_min, 1960)
    hm_offset = hm_start - y_min
    hm_years = list(range(hm_start, y_max + 1))
    hm_matrix = year_matrix[hm_offset:, hm_offset:].tolist()

    density = float(e_expected / (n_expected * (n_expected - 1))) if n_expected > 1 else 0.0
    elapsed_total = round(time.perf_counter() - t_start, 2)

    try:
        display_input_dir = spec.root_dir.relative_to(Path.cwd().resolve()).as_posix()
    except ValueError:
        display_input_dir = spec.root_dir.name

    atlas_data: dict[str, Any] = {
        "schema_version": "1.0.0",
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "build_seconds": elapsed_total,
        "provenance": {
            "input_kind": spec.kind,
            "run_label": spec.run_label,
            "input_dir": display_input_dir,
            "input_size_bytes": spec.total_input_bytes,
            "input_size_gb": round(spec.total_input_bytes / 1e9, 2),
            "reference_direction": EXPECTED_REFERENCE_DIRECTION,
            "reconciled_with_manifest": True,
        },
        "summary": {
            "node_count": n_expected,
            "edge_count": e_expected,
            "connected_nodes": n_expected - isolated_count,
            "isolated_nodes": isolated_count,
            "isolated_pct": round(100.0 * isolated_count / max(n_expected, 1), 2),
            "dangling_out_nodes": dangling_out_count,
            "density": density,
            "avg_degree": round(e_expected / max(n_expected, 1), 3),
            "max_in_degree": int(in_deg.max()) if n_expected > 0 else 0,
            "max_out_degree": int(out_deg.max()) if n_expected > 0 else 0,
            "year_min": y_min,
            "year_max": y_max,
            "canvas_size": canvas_size,
            "pagerank": {
                "damping": 0.85,
                "iterations": pr_iters,
                "l1_diff": pr_l1,
                "converged": pr_converged,
                "rank_sum": round(float(pagerank.sum()), 8),
            },
        },
        "images": {
            "constellation_full": "constellation_full.png",
            "constellation_edges": "constellation_edges.png",
            "constellation_nodes": "constellation_nodes.png",
            "temporal_full": "temporal_galaxy_full.png",
            "temporal_edges": "temporal_galaxy_edges.png",
            "temporal_nodes": "temporal_galaxy_nodes.png",
        },
        "domain_order": domain_order,
        "domains": domains_payload,
        "domain_matrix": domain_matrix.tolist(),
        "periods": {
            "labels": list(PERIODS),
            "paper_counts": period_paper_counts,
            "flows": period_matrix.tolist(),
        },
        "year_rings": year_rings,
        "yearly_timeline": yearly_timeline,
        "domain_growth": {
            "years": growth_years,
            "series": domain_year_counts,
        },
        "year_heatmap": {
            "years": hm_years,
            "matrix": hm_matrix,
        },
        "degree_ccdf": {
            "in_degree": build_degree_ccdf(in_deg),
            "out_degree": build_degree_ccdf(out_deg),
        },
        "hubs": hubs_payload,
        "backbone_edges": backbone_edges,
    }

    json_text = json.dumps(atlas_data, ensure_ascii=False, separators=(",", ":"))
    (output_dir / "atlas_data.json").write_text(json_text, encoding="utf-8")
    (output_dir / "atlas_data.js").write_text(
        f"window.__FULL_GRAPH_ATLAS_DATA__ = {json_text};\n",
        encoding="utf-8",
    )

    if not TEMPLATE_PATH.is_file():
        raise FileNotFoundError(f"Interactive Atlas HTML template missing: {TEMPLATE_PATH}")
    (output_dir / "index.html").write_text(
        TEMPLATE_PATH.read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    log(f"Done in {elapsed_total:.1f}s! Interactive Atlas ready at: {(output_dir / 'index.html').resolve()}")
    return atlas_data


def serve_output_dir(output_dir: Path, host: str = "127.0.0.1", port: int = 8095) -> None:
    """Serve the generated Full-Graph Atlas over local HTTP."""
    handler = partial(http.server.SimpleHTTPRequestHandler, directory=str(output_dir.resolve()))
    with socketserver.ThreadingTCPServer((host, port), handler) as httpd:
        print(f"Serving Full-Graph Atlas at http://{host}:{port}/ (Ctrl+C to stop)", flush=True)
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            pass


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Build a 100%-coverage HDR full-graph network visualization and interactive Atlas."
    )
    parser.add_argument(
        "--input-dir",
        type=Path,
        default=DEFAULT_INPUT_DIR,
        help="Built graph directory (Stage A canonical JSONL dir or Stage B Spark run dir).",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help="Output directory for high-res PNGs, atlas_data.json/js, and index.html.",
    )
    parser.add_argument(
        "--size",
        type=int,
        default=DEFAULT_CANVAS_SIZE,
        help="Square canvas resolution in pixels (default: 3072).",
    )
    parser.add_argument(
        "--pagerank-iters",
        type=int,
        default=40,
        help="Maximum power iterations for exact full-graph PageRank (default: 40).",
    )
    parser.add_argument(
        "--relax-iters",
        type=int,
        default=7,
        help="Force/Laplacian layout relaxation iterations over all edges (default: 7).",
    )
    parser.add_argument(
        "--top-hubs",
        type=int,
        default=700,
        help="Number of landmark hub papers to include in interactive vector overlay (default: 700).",
    )
    parser.add_argument(
        "--serve",
        action="store_true",
        help="Start a local HTTP server after building (or serve existing output with --serve-only).",
    )
    parser.add_argument(
        "--serve-only",
        action="store_true",
        help="Skip building and only serve an already-built --output-dir.",
    )
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8095)
    args = parser.parse_args(argv)

    if args.size < 256 or args.size > 8192:
        parser.error("--size must be between 256 and 8192")

    if not args.serve_only:
        build_full_graph_visualization(
            args.input_dir,
            args.output_dir,
            canvas_size=args.size,
            pagerank_iters=args.pagerank_iters,
            relax_iters=args.relax_iters,
            top_hubs_limit=args.top_hubs,
        )

    if args.serve or args.serve_only:
        serve_output_dir(args.output_dir, host=args.host, port=args.port)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
