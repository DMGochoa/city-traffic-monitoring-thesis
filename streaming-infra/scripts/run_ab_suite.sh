#!/bin/bash

set -o pipefail

echo "========================================"
echo "A/B SUITE: Producers, Consumers, Heavy"
echo "========================================"

echo ""
echo "1) A/B Producers (consumers=1)"
printf "y\n" | ./run_multiple_experiments.sh ab_producers || exit 1

echo ""
echo "2) A/B Consumers (producers=1)"
printf "y\n" | ./run_multiple_experiments.sh ab_consumers || exit 1

echo ""
echo "3) A/B Heavy Consumer (producers=1)"
printf "y\n" | ./run_multiple_experiments.sh ab_heavy || exit 1

echo ""
echo "Suite completada"
