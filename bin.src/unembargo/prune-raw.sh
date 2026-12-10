#!/bin/bash

# input: rucio Obs dataset name, one per line
#   e.g. raw:Dataset/LSSTCam/raw/Obs/20251101/MC_O_20251101_000035
# to test:
#   echo raw:Dataset/LSSTCam/raw/Obs/20120101/MC_O_20120101_000001 | bash <this_script>

source /cvmfs/sw.lsst.eu/almalinux-x86_64/lsst_distrib/w_2026_41/loadLSST.sh
setup obs_lsst

#export LOGFILE="/sdf/data/rubin/u/rubinmgr/transfer_embargo/logs-prune-raw/prune-raw-$(date +%Y%m%d-%H%M).log"
export LOGFILE="/tmp/logs-${myname}/${myname}-$(date +%Y%m%d-%H%M).log"

export LOCKFILE=/tmp/prune-raw.lockfile
if [ -f $LOCKFILE ]; then
  echo "LOCKFILE $LOCKFILE exist. Quit"
  exit 1
fi


logger() {
  while ! ln -s "$$" "$LOCKFILE" 2>/dev/null; do
    sleep 1
  done

  /bin/echo $(date +%Y%m%d-%H%M%S) $@ >> $LOGFILE

  /bin/rm "$LOCKFILE"
}


prune_n_delete () {
  exposure=$1
  dirs=$2

  if [ -z "$exposure" -o -z "$dirs" ]; then
    echo \$exposure and/or \$dirs are empty. Dangerous! Quit !
    exit
  fi

  echo "butler prune-datasets $exposure"
  logger butler prune-datasets --where "instrument='LSSTCam' and exposure=$exposure" \
                               --no-confirm --quiet \
                               --datasets raw --unstore --purge \
                               LSSTCam/raw/all embargo
  butler prune-datasets --where "instrument='LSSTCam' and exposure=$exposure" \
                        --no-confirm --quiet \
                        --datasets raw --unstore --purge \
                        LSSTCam/raw/all embargo 2> /dev/null

  echo "  delete $dirs"
  logger mc rm -r --force --quiet embargo_rw/rubin-summit/LSSTCam/$dirs
  mc rm -r --force --quiet embargo_rw/rubin-summit/LSSTCam/$dirs > /dev/null
}


n=0
nMax=10
while read ds; do
  echo $ds | awk -F\/ '{print $NF}' | grep -q ^MC
  if [ ! $? -eq 0 ]; then
    echo $ds: wrong dataset name
    exit
  else
    exposure=$(echo $ds | awk -F\/ '{print $NF}' | sed -e 's/MC_._//g; s/_0//g')
    dirs=$(echo $ds | sed -e 's+raw:Dataset/LSSTCam/raw/Obs/++g')
  fi
  if [[ ! $exposure =~ ^[0-9]{13}$ ]]; then
    echo "$exposure: wrong exposure format"
    exit
  fi
  prune_n_delete $exposure $dirs &
  ((n=n+1))
  if [ $n -ge $nMax ]; then
    wait 
    n=0
  fi
done
wait
