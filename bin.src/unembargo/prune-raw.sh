#!/bin/bash

# input: rucio Obs dataset name, one per line
#   e.g. raw:Dataset/LSSTCam/raw/Obs/20251101/MC_O_20251101_000035
# to test:
#   echo raw:Dataset/LSSTCam/raw/Obs/20120101/MC_O_20120101_000001 | bash <this_script>

source /cvmfs/sw.lsst.eu/almalinux-x86_64/lsst_distrib/w_2026_41/loadLSST.sh
setup obs_lsst

export LOGFILE="/sdf/data/rubin/u/rubinmgr/transfer_embargo/logs-prune-raw/prune-raw-$(date +%Y%m%d-%H%M).log"
mkdir -p $(dirname $LOGFILE)

export LOCKFILE=/tmp/prune-raw.lockfile
if [ -f $LOCKFILE -o -L $LOCKFILE ]; then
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
    return 1
  fi

  while [ -L "$LOCKFILE" ]; do
    sleep 1
  done

  echo "butler prune-datasets $exposure"
  logger butler prune-datasets --where "instrument='LSSTCam' and exposure=$exposure" \
                               --no-confirm --quiet \
                               --datasets raw --unstore --purge \
                               LSSTCam/raw/all embargo
  butler prune-datasets --where "instrument='LSSTCam' and exposure=$exposure" \
                        --no-confirm --quiet \
                        --datasets raw --unstore --purge \
                        LSSTCam/raw/all embargo 2> /dev/null
  # if the exposure does not exist, we will get the following is STDERR 
  # "lsst.daf.butler._exceptions.EmptyQueryResultError: Possible reasons for empty result:"
  # ""
  # not sure about the error message in other cases
  if [ $? -ne 0 ]; then
    logger "FAIL: butler prune-datasets $exposure. Skip the storage deletion"
    echo "FAIL: butler prune-datasets $exposure. Skip the storage deletion"
    return 1
  else
    logger "SUCC: butler prune-datasets $exposure"
  fi

  echo "  delete $dirs, exposure $exposure"
  logger mc rm -r --force --quiet embargo_rw/rubin-summit/LSSTCam/$dirs
  mc rm -r --force --quiet embargo_rw/rubin-summit/LSSTCam/$dirs > /dev/null
  if [ $? -ne 0 ]; then
    logger "FAIL: delete $dirs, exposure $exposure"
    echo "  FAIL: delete $dirs, exposure $exposure"
    return 1
  else
    logger "SUCC: delete $dirs, exposure $exposure"
  fi 
}


n=0
nMax=10
while read ds; do
  echo $ds | awk -F\/ '{print $NF}' | grep -q ^MC
  if [ ! $? -eq 0 ]; then
    echo $ds: wrong dataset name
    /bin/rm $LOCKFILE
    exit
  else
    # check if the dataset is in Rucio and has 3 safe copied, by checking the SafeCopies attribute
    # Should be like:
    #   SafeCopies:  USDF,TRSE,FrDF
    rucio did metadata list --plugin json $ds | grep SafeCopies | grep -i USDF | grep -i FrdF | grep -q -i TRSE
    if [ $? -ne 0 ]; then 
      echo "Rucio SafeCopies requirement is not meet. Skip $ds"
      continue
    fi

    exposure=$(echo $ds | awk -F\/ '{print $NF}' | sed -e 's/MC_._//g; s/_0//g')
    dirs=$(echo $ds | sed -e 's+raw:Dataset/LSSTCam/raw/Obs/++g')
  fi
  if [[ ! $exposure =~ ^[0-9]{13}$ ]]; then
    echo "$exposure: wrong exposure format"
    /bin/rm $LOCKFILE
    exit
  fi

  # Set a barrier so that all nMax children start at about the
  # same time - make it easier to read the screen output
  ln -s "$$" "$LOCKFILE" 2>/dev/null
  prune_n_delete $exposure $dirs &
  ((n=n+1))
  if [ $n -ge $nMax ]; then
    /bin/rm $LOCKFILE
    wait 
    n=0
  fi
done
/bin/rm -f $LOCKFILE
wait
