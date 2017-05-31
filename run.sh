#!/bin/bash

cd examples
mvn exec:java -Dexec.mainClass=org.bitcoinj.examples.DietExample -Dexec.args=../debug.properties

