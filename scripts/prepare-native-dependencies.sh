#!/usr/bin/env bash
set -euo pipefail

boost_version=1.86.0
boost_archive_version=1_86_0
boost_sha256=1bed88e40401b2cb7a1f76d4bab499e352fa4d0c5f31c0dbae64e24d34d7513b
boost_url="https://archives.boost.io/release/${boost_version}/source/boost_${boost_archive_version}.tar.bz2"
libtorrent_commit=740a0b9aeabe00e762cc0efe4a0f27593db2550b
libtorrent_tag=v2.0.12
try_signal_commit=105cce59972f925a33aa6b1c3109e4cd3caf583d

if [[ $# -ne 1 ]]; then
    echo "usage: $0 OUTPUT_DIRECTORY" >&2
    exit 2
fi

output_root=$1
downloads="$output_root/downloads"
sources="$output_root/sources"
mkdir -p "$downloads" "$sources"

file_sha256() {
    if command -v shasum >/dev/null 2>&1; then
        shasum -a 256 "$1" | awk '{print $1}'
    else
        sha256sum "$1" | awk '{print $1}'
    fi
}

boost_archive="$downloads/boost_${boost_archive_version}.tar.bz2"
if [[ ! -f "$boost_archive" \
    || "$(file_sha256 "$boost_archive")" != "$boost_sha256" ]]; then
    rm -f "$boost_archive.download"
    curl --fail --location --retry 5 --retry-all-errors --silent --show-error \
        --output "$boost_archive.download" \
        "$boost_url"
    if [[ "$(file_sha256 "$boost_archive.download")" != "$boost_sha256" ]]; then
        echo "checksum mismatch for downloaded $boost_archive" >&2
        exit 1
    fi
    mv "$boost_archive.download" "$boost_archive"
fi
if [[ "$(file_sha256 "$boost_archive")" != "$boost_sha256" ]]; then
    echo "checksum mismatch for $boost_archive" >&2
    exit 1
fi

boost_source="$sources/boost_${boost_archive_version}"
if [[ ! -f "$boost_source/boost/version.hpp" ]]; then
    cmake -E remove_directory "$boost_source"
    tar -xjf "$boost_archive" -C "$sources"
fi

libtorrent_source="$sources/libtorrent-2.0.12"
if [[ ! -d "$libtorrent_source/.git" ]]; then
    cmake -E remove_directory "$libtorrent_source"
    git clone \
        --branch "$libtorrent_tag" \
        --depth 1 \
        --no-checkout \
        https://github.com/arvidn/libtorrent.git \
        "$libtorrent_source"
    git -C "$libtorrent_source" checkout --detach "$libtorrent_commit"
fi
if [[ "$(git -C "$libtorrent_source" rev-parse HEAD)" != "$libtorrent_commit" ]]; then
    echo "libtorrent source does not match the pinned commit" >&2
    exit 1
fi
if [[ ! -f "$libtorrent_source/deps/try_signal/LICENSE" ]]; then
    git -C "$libtorrent_source" submodule update \
        --init \
        --depth 1 \
        deps/try_signal
fi
if [[ "$(git -C "$libtorrent_source/deps/try_signal" rev-parse HEAD)" != "$try_signal_commit" ]]; then
    echo "try_signal source does not match the pinned commit" >&2
    exit 1
fi

patched_file_states=(
    'include/libtorrent/aux_/posix_storage.hpp:79e0075f726713d2b424e4aa7eee9ad095a99c71b6e6212df58c2bf843702397:ec5f013e310b0dcbdf1ad0c01ed9ca737d609b2ab89bca85a0847809f15cf2c8'
    'include/libtorrent/piece_picker.hpp:6ae3439ee94a0511b550874e49abd56f5df261d662bb6f1b63d0c674908b0851:939c614a2cdb77741ae278bae573c1866d8df461f93cff87b4253ca2df6cb903'
    'include/libtorrent/posix_disk_io.hpp:364729e6ef187087c617d9e90aa5496874d8cf3f4a50f81b8d5c2c837409f979:1f81a735a9ef057e98c5fe0f49d4125a6f28bf3e759237c713732396f0c2b23d'
    'include/libtorrent/settings_pack.hpp:101e5bd1561765eedfe498e753cc23cb66611bf8a47b66455497fb91e7514d67:f0a2af9a8045f0c6cad24e37115db93a760c5121806740e1d321ae32bf027de2'
    'include/libtorrent/torrent.hpp:f9da4c3df6fa52718106e5862f8e6df85bb614b2d8395e584830ff539ecb92c3:21c130c70ce6ab6ef533f5bb6f837024ce996a2173527267901b3d10a160a0ce'
    'include/libtorrent/torrent_handle.hpp:97638a77492f9c9a11e40e82eeb522dd9bab0e3a1ff6596be0594bcaa8ce8019:f8f11b2844ce59793dd1028a1402f5044d392defaa66831b6302f0c1d67fec3c'
    'src/bt_peer_connection.cpp:390a7c9a1c91babc0227a657979773662dfdea2e1f0eab03e9d07f1bc2280448:7be7682e3177ca84e749f21d9c2dd6db65f301559ba7f44aa06ae87c4d8c08c5'
    'src/enum_net.cpp:4e97a556d64a57df6176bada627526e1f8a00ef8c7ad0d86ca6d06b52a8301b7:19db38bc56229b36e6533e0aebb337fc834d7930e4c243f6d59c21acbd20f614'
    'src/piece_picker.cpp:d82140e1d9c4b3ba4a93a4ad7106c015d8a83e0f325b519acadc019cd29e7a6c:b2190079cd728014553690aed225e46e5ae66105bfebdc46cb028ad74c4246ba'
    'src/posix_disk_io.cpp:4eced31ddff500eafa0dd9796150cd123413facba1021d07056764ae2c8487ea:301d5d74ddd85a4d408f2003ffa398ae2e72d8fc568c175b95b64ad3517a2fa8'
    'src/posix_storage.cpp:6c139d9e1834d8e9ebedbcf21b3e15781c955d94836c8bee35f02f20a9b2ffc9:3bac59d1b4796c1e4fb0070a578899f40384fdadc65f03a675a06ca4eab58ce8'
    'src/session_impl.cpp:e33778939a03634f7ca588752f924afcdf790ac48ddd2a127af71e00f34d1c65:01da1fa6c7ffd9f9e189d461b2195ef1498ffce487fab14f6bed05b0186329b0'
    'src/settings_pack.cpp:059759d20da14fc8ada6177df77562addda1a033ef6fe08edf631f757dfd9bf4:7e938dba3b5d3d0184b1446e6c8e82406d1196f241cc60414ca6224bec682a10'
    'src/torrent.cpp:d0b8d64c54583cb9287d20aaf5ea5bc2e85cbf0caa5d5c9df42f40c77187d185:f66709a1dd0360bedcb483e7ff0e5524cb87de09141030a2235126d90a402a47'
    'src/torrent_handle.cpp:9f8c985b4bff1fbf160fa8a68a4e808eb9a60caf10b853c1b29d08bea7fcb5fe:ee7370dc94982be9868afc6572ca41d5f98ca744ffcaff64fe7ed31e823598a2'
    'src/ut_metadata.cpp:aaea791fac2c0ec3caed5b2f153650ef41c7342a4e13b43f28970a87160ca48c:1661e97d9821ecb8676d930dd43db1ded330459335d9244c57f13fc3c7cffe88'
)
late_patched_files=(
    include/libtorrent/aux_/posix_storage.hpp
    include/libtorrent/posix_disk_io.hpp
    src/posix_disk_io.cpp
    src/posix_storage.cpp
    src/ut_metadata.cpp
)
legacy_patched_hashes=(
    'include/libtorrent/aux_/posix_storage.hpp:29152aa3ce849ff81d95ae2387e21129ede14a602065c5338cad90f0cdc555f1'
    'include/libtorrent/torrent.hpp:e5e1c75bdfefdeb3c197b449bfa4758aa070e7e11001f4cb5c21e0f5e7824c8b'
    'include/libtorrent/torrent.hpp:9b778c5cc168761044cd5fc7e839bacfcf900bb32814c6262715eb954c94ba09'
    'include/libtorrent/torrent_handle.hpp:81ddf093070fa04d464f726881f8f232245b87a0f29685f5e96ffa58c2ec856d'
    'src/piece_picker.cpp:7d7229f55a051d9d785053341a05000a1caa4f4bdf2d36e703716a4e501999ae'
    'src/posix_disk_io.cpp:50542102b0d345fbc5685f6b7285611fe9685278dcfdd3c27713b478a99933c2'
    'src/posix_storage.cpp:4dc499475da7d7d1191b0be62f9bf4ce2eb4ac0034d8fa2739450571748d9e31'
    'src/posix_storage.cpp:8216058c51305acde4d846783e334983223a81959f181f54a9629390c30dc62b'
    'src/session_impl.cpp:1d25c8d56d7342db5be0e5cf147955ca97542f52d490203fe6408a6acc15d702'
    'src/session_impl.cpp:23a77b31941aca6090f79517ede37bb96b1cf6af1b9834d616bcfff1da5bfd37'
    'src/session_impl.cpp:e9e7716829023651072714fa26e39f19326df8d3ec7104a82b7288abb6cb044c'
    'src/torrent.cpp:47f9596d17153e8527871f3cb7172948e7aa879c576de3722876afd0ab0def04'
    'src/torrent.cpp:7bfc67cc542e10773989f41e7c910840d1823d88eaa6f34d9c79cfcf8ebc30a1'
    'src/torrent.cpp:c9004eeb38e724110ccb3cf8c2ebd15ff692d5feaff6ee104b7d42e18da177f1'
    'src/torrent.cpp:eb4e11a05a73c63d5390401d0fa451fb9066ac0e00bac97fe41da8b8f7156d41'
    'src/torrent.cpp:40ac20156ad7c72c03dfe8b45eb9a5c67b7f35b571bb7078e62bf80dbad45d62'
    'src/torrent_handle.cpp:65925b73cfd51c8ff1d459dea306acbb9aed1960a0bc277affdf28bb24ed6bf4'
)
source_state=
expected_modified_files=
for specification in "${patched_file_states[@]}"; do
    file=${specification%%:*}
    hashes=${specification#*:}
    original_hash=${hashes%%:*}
    patched_hash=${hashes#*:}
    actual_hash=$(file_sha256 "$libtorrent_source/$file")
    if [[ "$actual_hash" == "$original_hash" ]]; then
        if [[ " ${late_patched_files[*]} " == *" $file "* ]]; then
            continue
        fi
        file_state=original
    elif [[ "$actual_hash" == "$patched_hash" ]]; then
        file_state=patched
        expected_modified_files+="$file"$'\n'
    else
        file_state=
        for legacy_state in "${legacy_patched_hashes[@]}"; do
            if [[ "$legacy_state" == "$file:$actual_hash" ]]; then
                file_state=patched
                expected_modified_files+="$file"$'\n'
                break
            fi
        done
        if [[ -z "$file_state" ]]; then
            echo "libtorrent source has an unexpected change in $file" >&2
            exit 1
        fi
    fi
    if [[ -n "$source_state" && "$source_state" != "$file_state" ]]; then
        echo "libtorrent source is only partially patched" >&2
        exit 1
    fi
    source_state=$file_state
done

actual_modified_files=$(git -C "$libtorrent_source" diff --name-only | LC_ALL=C sort)
expected_modified_files=$(printf '%s' "$expected_modified_files" | LC_ALL=C sort)
if [[ "$actual_modified_files" != "$expected_modified_files" ]]; then
    echo "libtorrent source contains changes outside the verified patch set" >&2
    exit 1
fi
if [[ -n "$(git -C "$libtorrent_source" ls-files --others --exclude-standard)" ]]; then
    echo "libtorrent source contains unexpected untracked files" >&2
    exit 1
fi

echo "prepared Boost ${boost_version} and libtorrent ${libtorrent_tag}"
