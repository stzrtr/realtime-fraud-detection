#!/bin/bash
sudo dnf install -y @development-tools
sudo dnf install -y librdkafka-devel
pip install -r requirements.txt
sudo dnf install -y docker-cli docker-compose
