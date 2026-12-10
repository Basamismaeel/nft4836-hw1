#!/bin/bash
# Simple helper to build and run the jobs.
#   ./run.sh build                  compile into hw1.jar
#   ./run.sh load                   copy books + stopwords into HDFS
#   ./run.sh bigram                 run BigramCount twice (all / without stopwords)
#   ./run.sh avg food|movies        run GroupAverage (put the csv in HDFS first)
BASE=${HDFS_BASE:-/user/$(whoami)/hw1}

case "$1" in
  build)
    mkdir -p build
    javac -cp "$(hadoop classpath)" -d build src/*.java
    jar cf hw1.jar -C build .
    ;;
  load)
    hdfs dfs -mkdir -p "$BASE/books"
    hdfs dfs -put -f books/*.txt "$BASE/books/"
    hdfs dfs -put -f stopwords.txt "$BASE/stopwords.txt"
    ;;
  bigram)
    hdfs dfs -rm -r -f "$BASE/out_all" "$BASE/out_nostop"
    hadoop jar hw1.jar BigramCount "$BASE/books" "$BASE/out_all"
    hadoop jar hw1.jar BigramCount "$BASE/books" "$BASE/out_nostop" "$BASE/stopwords.txt"
    ;;
  avg)
    hdfs dfs -rm -r -f "$BASE/out_$2"
    hadoop jar hw1.jar GroupAverage "$2" "$BASE/$2" "$BASE/out_$2"
    ;;
  *)
    sed -n '2,6p' "$0"
    ;;
esac
