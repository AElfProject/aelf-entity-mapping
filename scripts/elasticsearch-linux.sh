#!/bin/bash
wget https://artifacts.elastic.co/downloads/elasticsearch/elasticsearch-7.15.1-linux-x86_64.tar.gz
tar xzvf elasticsearch-7.15.1-linux-x86_64.tar.gz
cd elasticsearch-7.15.1/
# Use this distribution's JDK rather than the runner's JAVA_HOME.
export ES_JAVA_HOME="$PWD/jdk"
bin/elasticsearch -d
sleep 30
curl http://127.0.0.1:9200
