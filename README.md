# Banking transaction fraud detection
Real-time rule-based fraud detection using Apache Kafka, designated for Practical Work.
* `producer_ui.py`: UI for generating transactions
* `consumer_ui.py`: UI for consuming transactions and fraud detection mechanism (to *.db)
* `scorer_consumer.py`: CLI for consuming transactions and fraud detection mechanism (to *.csv, used for analyze verdict drivers)
* `analyze_verdict_drivers.py`: Analyze each transactions using LightGBM
* `generate_realistic_data.py`: Generate each transactions without waiting for each transactions to be generated (using uniform dist.)
* `stresstest.py`: Same as the one in Producer UI, but CLI-based. Best for huge samples
### Initialization
```
git clone https://github.com/stzrtr/kafka-fraud-detection
cd kafka-fraud-detection
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
docker compose up -d
```
### Usages
Window #1
```
python consumer_ui.py
```
Then `Ctrl`+`Left click` to open the link

\
Window #2
```
python producer_ui.py
```
Then `Ctrl`+`Left click` to open the link

\
Window #3
```
python scorer_consumer.py
```

Or much easier, you can just execute `run.sh`. This will create 3 `tmux` sessions.\
If you ask me why I keep it waiting for `SIGINT` that's on purpose :) you can always run `run.sh` in tmux if you want to leave it running though
```
chmod +x run.sh
./run.sh
```

Also, `install.sh` only works on Fedora (or CentOS and RHEL) because I'm too lazy to create if-else cases for other distro haha lol

</br>

1. Create a user or just use the sample provided
2. Send one transaction, or stress-test

</br>

CSV-formatted output can use the `scorer_consumer.py` instead, best combined with `stresstest.py` or `generate_realistic_data.py`. Then analyze with `analyze_verdict_drivers.py`.
