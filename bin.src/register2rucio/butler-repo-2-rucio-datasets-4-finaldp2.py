#!/usr/bin/env python

'''
This script will split a butler repo's RUN collection(s) into Rucio datasets
It will create a number of refs_XXXXXXXX.txt files at
 <UUIDDIR>/<datasetType>, with each file contains
 1. First line: # <Rucio_dataset_DID_name> <N_files to be attached to the DID>
    DID_name: Dataset/{datasetType}-{ver}{index:06d}.
    ({ver}{index:06d} replace {index:08d} so that edp2 uses 00xxxxxx and fdp2
     uses 01xxxxxx)
 2. The rest of lines: butler dateset UUIDs (their LFNs will be attached to the
    DID
'''


import os
import hashlib
from datetime import date
from lsst.daf.butler import Butler, CollectionType, _exceptions

# Adjust the following

repoName = '/sdf/data/rubin/u/yangw/repos/fdp2'
rootChain = '*'   # leave it to '*' means processing all RUN collections
UUIDDIR = "/sdf/data/rubin/u/yangw/uuids/fdp2"  # this is the output directory
ver="01"  # edp2 uses 00, fdp2 uses 01

###########
rucioScope = "dp2"
maxDIDperDataset = 50000



def remove_refs_in_rucio(refs: list, scope: str = rucioScope) -> list:
    """ Remove all refs that is already known to Rucio

        NOT IMPLEMENTED

    Parameters
    ----------
    refs : list
        Butler DatasetRef
    scope : str
        Rucio scope. By convention it is also the Butler repo name

    Returns
    -------
    A list of Butler DatasetRef unknown to Rucio
    """

    return refs


workingSetOfRefs = []


def register_refs_to_rucio(
    refsChunk: list,
    datasetType: str,
    index: int,
    maxItems: int
):
    """ Create the a list of butler dataset UUIDs to be added to the Rucio
        The first line contains info about the Rucio dataset DID name

    Parameters
    ----------
    refsChunk : list
        A list of refs to be added to the workingSetOfRefs
    collection : str
        butler collection name
    datasetType : str
        butler dataset type
    index : int
        An index number added to the end of the Rucio dataset name in case
        there are too many dataset from the same collection/datasetType/CYQ
    maxItems : int
        Maximum number of item in workingSetOfRefs after which the current
        working set should be put in a Rucio dataset

    Returns
    -------
    index : int
        The index for the next refsChunk
    """

    global workingSetOfRefs
    workingSetOfRefs.extend(refsChunk)
    while len(workingSetOfRefs) > maxItems:

        # Note: No element in rucioDatasetName contains a dash '-'
        # except {collection}
        rucioDatasetName = f'Dataset/{datasetType}-{ver}{index:06d}'

        if maxItems == 0:
            maxItems = len(workingSetOfRefs)
        lines = [f'# {rucioDatasetName} {maxItems}\n']

        for ref in workingSetOfRefs[0:maxItems]:
            lines.append(f'{str(ref.id)}\n')

        uuiddir = f'{UUIDDIR}/{datasetType}'
        os.makedirs(uuiddir, exist_ok=True)
        uuidfile = f'{uuiddir}/refs_{hashlib.md5(rucioDatasetName.encode('utf-8')).hexdigest()}'
        with open(uuidfile, 'w') as f:
            f.writelines(lines)
        print(f'{uuidfile} : {rucioDatasetName} : {maxItems}')
        workingSetOfRefs = workingSetOfRefs[maxItems:]
        index += 1
    return index


# Initialize Butler
butler = Butler(repoName)

run_collections = sorted(butler.collections.query(
    expression=rootChain,
    collection_types={CollectionType.RUN},
    flatten_chains=True
))


dataset_types = []
for x in butler.registry.queryDatasetTypes():
    if x.name == 'raw':
        continue
    dataset_types.append(x.name)

for datasetType in dataset_types:
    """
    # Test if we can include all collections of the datasetType in on shot
    try:
        # print(f"Debug: Query dataset type {datasetType}")
        x = butler.query_datasets(
            dataset_type=datasetType,
            collections='*',
            find_first=False,
            order_by="ingest_date",
            limit=maxDIDperDataset
        )
        # refs = list(set(x))  # remove redundent
        refs = x
    except _exceptions.EmptyQueryResultError:
        refs = []

    if len(refs) < maxDIDperDataset:
        newRefsChunk = remove_refs_in_rucio(refs)

        register_refs_to_rucio(
            refsChunk=newRefsChunk,
            datasetType=datasetType,
            index=1,
            maxItems=0
        )
        continue

    # has too many files, chop them to smaller group

    # print("Debug: starting the loop")
    """

    index = 1
    for collection in run_collections:
        try:
            refs = butler.query_datasets(
                dataset_type=datasetType,
                collections=collection,
                find_first=False,
                order_by="ingest_date",
                limit=None
            )
        except _exceptions.EmptyQueryResultError:
            refs = []

        refsChunk = []
        for ref in refs:
            refsChunk.append(ref)
            if len(refsChunk) == 1000:
                newRefsChunk = remove_refs_in_rucio(refsChunk, scope=rucioScope)
                index = register_refs_to_rucio(
                    refsChunk=newRefsChunk,
                    datasetType=datasetType,
                    index=index,
                    maxItems=maxDIDperDataset
                )
                refsChunk = []
        newRefsChunk = remove_refs_in_rucio(refsChunk, scope=rucioScope)
        index = register_refs_to_rucio(
            refsChunk=newRefsChunk,
            datasetType=datasetType,
            index=index,
            maxItems=maxDIDperDataset
        )
    register_refs_to_rucio(
        refsChunk=newRefsChunk,
        datasetType=datasetType,
        index=index,
        maxItems=0
    )
