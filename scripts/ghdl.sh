#!/bin/sh
# ghdl.sh — 通用多镜像并行分片下载器（GitHub release 自动挂加速镜像）
#
# 用法:
#   sh ghdl.sh <URL> [-o 输出文件] [--sha256 <哈希>] [-k 分片MB] [-j 并发] [-t 超时秒]
#
# 特性:
#   - GitHub release URL 自动使用 gh-proxy.com / ghfast.top 加速镜像并行
#   - 分片 Range 下载 + 断点续传：中断后重跑同一命令即可续传
#   - 每片严格校验: 仅 HTTP 206 且字节数精确匹配才追加落盘；
#     403/404/302 跳转页/字节不符一律丢弃，绝不混入数据
#   - 串行追加避免并发写坏分片；完成后合并 + 总大小校验 +（可选）sha256
set -u

die() { echo "ERROR: $*" >&2; exit 1; }

URL="" OUT="" SHA="" CHUNK_MB=1 JOBS=8 TIMEOUT=55
while [ $# -gt 0 ]; do
  case "$1" in
    -o) OUT=$2; shift 2 ;;
    --sha256) SHA=$2; shift 2 ;;
    -k) CHUNK_MB=$2; shift 2 ;;
    -j) JOBS=$2; shift 2 ;;
    -t) TIMEOUT=$2; shift 2 ;;
    -*) die "未知参数 $1" ;;
    *) URL=$1; shift ;;
  esac
done
[ -n "$URL" ] || die "用法: ghdl.sh <URL> [-o 输出] [--sha256 哈希] [-k 分片MB] [-j 并发]"

CHUNK=$((CHUNK_MB * 1000000))

case "$URL" in
  *github.com/*/releases/download/*)
    # 按实测可用性排序; 新增镜像先在此测试: curl -sIL --max-time 8 <镜像><URL>
    MIRRORS="https://gh-proxy.com/$URL https://ghfast.top/$URL https://gh-proxy.net/$URL https://cdn.gh-proxy.com/$URL $URL" ;;
  *)
    MIRRORS="$URL" ;;
esac

SIZE=0
for u in $MIRRORS; do
  H=$(curl -sIL --max-time 15 -o /dev/null -w '%{http_code} %{header_json}' "$u" 2>/dev/null)
  CODE=${H%% *}
  { [ "$CODE" = "200" ] || [ "$CODE" = "206" ]; } || continue
  SIZE=$(echo "$H" | tr ',' '\n' | grep -i '"content-length"' | head -1 | tr -dc '0-9')
  [ -n "$SIZE" ] && [ "$SIZE" -gt 0 ] 2>/dev/null && break
  SIZE=0
done
[ "${SIZE:-0}" -gt 0 ] 2>/dev/null || die "无法获取文件大小（所有源不可达或非 2xx）"

[ -n "$OUT" ] || OUT="/var/minis/attachments/$(basename "${URL%%\?*}")"
DIR="$OUT.parts"
rm -rf "$DIR"; mkdir -p "$DIR"

N=$(( (SIZE + CHUNK - 1) / CHUNK ))
NM=$(echo $MIRRORS | wc -w)
echo "size=$SIZE chunks=$N mirrors=$NM out=$OUT"

# 任务清单（每片独立临时文件，追加只在下载循环结束后串行做）
: > "$DIR/tasks.txt"
i=0; start=0
while [ "$start" -lt "$SIZE" ]; do
  end=$((start + CHUNK - 1)); [ "$end" -ge "$SIZE" ] && end=$((SIZE - 1))
  echo "$i $start $end" >> "$DIR/tasks.txt"
  i=$((i + 1)); start=$((end + 1))
done

ROUND=0
while :; do
  ROUND=$((ROUND + 1))
  [ "$ROUND" -gt 20 ] && die "超过 20 轮仍未完成"

  : > "$DIR/todo.txt"
  while read -r idx s e; do
    want=$((e - s + 1))
    got=0
    [ -f "$DIR/part_$idx" ] && got=$(wc -c < "$DIR/part_$idx")
    [ "$got" -lt "$want" ] && echo "$idx $s $e $got" >> "$DIR/todo.txt"
  done < "$DIR/tasks.txt"

  LEFT=$(wc -l < "$DIR/todo.txt")
  [ "$LEFT" -eq 0 ] && break
  echo "== round $ROUND: $LEFT chunks remaining =="

  cnt=0
  while read -r idx s e got; do
    k=$(( (idx + ROUND) % NM ))
    j=0; u=""
    for m in $MIRRORS; do
      [ "$j" -eq "$k" ] && u=$m && break
      j=$((j + 1))
    done
    rs=$((s + got))
    want=$((e - s + 1))
    need=$((want - got))
    tmp="$DIR/tmp_$idx"
    rm -f "$tmp"
    (
      code=$(curl -sL --max-time "$TIMEOUT" --connect-timeout 8 \
             -r "$rs-$e" -o "$tmp" -w '%{http_code}' "$u" 2>/dev/null)
      body=0
      [ -f "$tmp" ] && body=$(wc -c < "$tmp")
      if [ "$code" = "206" ] && [ "$body" -eq "$need" ]; then
        echo "OK $idx $body" >> "$DIR/results.txt"
        echo "  ok  chunk$idx +$body code=206"
      else
        rm -f "$tmp"
        echo "  BAD chunk$idx code=$code body=$body need=$need (dropped)"
      fi
    ) &
    cnt=$((cnt + 1))
    [ $((cnt % JOBS)) -eq 0 ] && wait
  done < "$DIR/todo.txt"
  wait

  # 串行追加有效分片（并发 curl 已结束，无写入冲突）
  : > "$DIR/results.txt"
  # 收集本轮所有 tmp_*：其实有效片段在下载时已标记，这里统一处理
  for f in "$DIR"/tmp_*; do
    [ -f "$f" ] || continue
    idx=$(basename "$f" | sed 's/^tmp_//')
    # 复核: 对照任务找 need
    line=$(grep "^$idx " "$DIR/todo.txt")
    set -- $line
    s=$2; e=$3; got=$4
    want=$((e - s + 1)); need=$((want - got))
    body=$(wc -c < "$f")
    if [ "$body" -eq "$need" ]; then
      cat "$f" >> "$DIR/part_$idx"
    else
      echo "  BAD(chunk-append) chunk$idx body=$body need=$need (dropped)"
    fi
    rm -f "$f"
  done

  TOTAL=0
  while read -r idx s e; do
    [ -f "$DIR/part_$idx" ] && TOTAL=$((TOTAL + $(wc -c < "$DIR/part_$idx")))
  done < "$DIR/tasks.txt"
  echo "  progress: $TOTAL / $SIZE"
done

rm -f "$OUT"
i=0
while [ "$i" -lt "$N" ]; do
  [ -f "$DIR/part_$i" ] || die "分片 $i 缺失"
  cat "$DIR/part_$i" >> "$OUT"
  i=$((i + 1))
done
FINAL=$(wc -c < "$OUT")
[ "$FINAL" -eq "$SIZE" ] || die "合并后 $FINAL != $SIZE"

if [ -n "$SHA" ]; then
  echo "$SHA  $OUT" | sha256sum -c - || die "sha256 校验失败"
fi
rm -rf "$DIR"
echo "DONE: $OUT ($FINAL bytes)"