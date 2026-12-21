set -e # stop if anything breaks
# Usage:
#   ./get_data.sh           the data used in the reports (default, reproducible)
#   ./get_data.sh --latest  the current MusicBrainz / ListenBrainz dumps (other numbers than the reports)
#
# The data used in the reports: the 12 ListenBrainz dumps of 6-18 October 2026 (Part 1; Parts 2
# and 3 use the first 3), the MusicBrainz tables, and the Part 1 artist/area tables. MetaBrainz
# no longer serves these dumps (the current ones give other numbers), so we host our copy as a
# GitHub release (CC0 data).

if [ "$1" != "--latest" ]; then
URL="https://github.com/Zimori/dpa-project/releases/download/data_for_oct2026"
FILES="lb-2702-20261006-000002.tar.gz lb-2704-20261007-000002.tar.gz lb-2706-20261008-000002.tar.gz lb-part1-9-other-dumps.tar mbdump.tar.bz2 processed-part1.tar.gz"

mkdir -p data/raw/mb data/processed
cd data

for f in ${FILES}; do
    echo "fetching ${f}..."
    curl -fL "${URL}/${f}" -o "${f}"
done
sha256sum -c ../SHA256SUMS

tar -xzf lb-2702-20261006-000002.tar.gz -C raw/mb
tar -xzf lb-2704-20261007-000002.tar.gz -C raw/mb
tar -xzf lb-2706-20261008-000002.tar.gz -C raw/mb
tar -xf lb-part1-9-other-dumps.tar -C raw/mb
tar -xjf mbdump.tar.bz2 -C raw/mb
tar -xzf processed-part1.tar.gz

rm -f ${FILES}
echo "Data acquired successfully."
exit 0
fi

# --latest: the original download of the current dumps.
# Mixing them with the report data would change the results, so it needs an empty data/raw/mb.
if [ -n "$(ls -A data/raw/mb 2>/dev/null)" ]; then
    echo "data/raw/mb is not empty: use --latest in a fresh clone of the repository." >&2
    exit 1
fi
# build data folder
mkdir -p data/raw data/processed data/raw/mb

# there we gather data from web sources

# fetch the current live dump directory name ()
LATEST=$(curl -sL https://data.metabrainz.org/pub/musicbrainz/data/fullexport/LATEST)
echo "latest musicbrainz dump OK"
MBFOLDER="data/raw/mb"

curl -L "https://data.metabrainz.org/pub/musicbrainz/data/fullexport/${LATEST}/mbdump.tar.bz2" \
     -o "${MBFOLDER}/mbdump.tar.bz2"

# curl -L https://data.metabrainz.org/pub/musicbrainz/listenbrainz/incremental/listenbrainz-dump-2702-20261006-000002-incremental/listenbrainz-spark-dump-2702-20261006-000002-incremental.tar -o ${MBFOLDER}/0610dump.tar
# echo "fetching October 7 dataset"
# echo "fetching October 6 dataset"
# curl -L https://data.metabrainz.org/pub/musicbrainz/listenbrainz/incremental/listenbrainz-dump-2704-20261007-000002-incremental/listenbrainz-spark-dump-2704-20261007-000002-incremental.tar -o ${MBFOLDER}/0710dump.tar
# echo "fetching October 8 dataset"
# curl -L https://data.metabrainz.org/pub/musicbrainz/listenbrainz/incremental/listenbrainz-dump-2706-20261008-000002-incremental/listenbrainz-spark-dump-2706-20261008-000002-incremental.tar -o ${MBFOLDER}/0810dump.tar

DUMPS=$(curl -sL https://data.metabrainz.org/pub/musicbrainz/listenbrainz/incremental/ \
    | grep -oP 'listenbrainz-dump-\d+-\d+-\d+-incremental' \
    | sort -uV \
    | awk -F'-' '!seen[$4]++' ) # we filter by the date of the dump, taking only the first occurence (latest dump of the day)

for dump in ${DUMPS}; do
    id_dump=${dump#listenbrainz-dump-}
    echo "fetching ${dump}..."
    curl -L https://data.metabrainz.org/pub/musicbrainz/listenbrainz/incremental/${dump}/listenbrainz-spark-dump-${id_dump}.tar \
        -o${MBFOLDER}/${id_dump}.tar
done

echo "datasets fetched, now proceeding to the uncompression of these"
# small loop to extract every file
for archive in ${MBFOLDER}/*.tar; do
    tar -xvf "$archive" -C "${MBFOLDER}"
done

# we extract the only 5 tables we need (--occurence to stop reading when found and lbzip2 for multi-thread for decompression)
tar -I lbzip2 --occurrence -xvf "${MBFOLDER}/mbdump.tar.bz2" -C "${MBFOLDER}/" mbdump/artist mbdump/area mbdump/l_artist_artist mbdump/link mbdump/link_type

echo "removing archive files..."
rm -f "${MBFOLDER}/mbdump.tar.bz2" "${MBFOLDER}"/*.tar

echo "Data acquired succesfully."
