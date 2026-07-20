#!/bin/bash
# batch_merge.sh
# Wraps the cpp_merger executable for Condor submission

# 1. Setup the environment
# source /cvmfs/sft.cern.ch/lcg/views/setupViews.sh LCG_105 x86_64-el9-gcc11-opt

echo "Running merge_production..."
echo "Arguments: $@"
source /afs/cern.ch/user/l/lcook/analysis_tools/scripts/sourceRoot.sh

/afs/cern.ch/user/l/lcook/analysis_tools/cpp_merger/merge_production "$@"
