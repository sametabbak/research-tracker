#!/bin/bash
# Analiz Bul — fiyatları bu Mac'ten tara.
# Bazı üniversite siteleri GitHub'dan açılmıyor ama Türkiye'deki bir bilgisayardan
# açılıyor. Bu dosyaya çift tıklayın: siteleri okur, sonuçları staging'e yazar.
# Hiçbir şeyi yayınlamaz; onay yine inceleme panelinden verilir.

REPO="${ANALIZBUL_REPO:-https://github.com/sametabbak/research-tracker.git}"
DIR="${ANALIZBUL_DIR:-$HOME/Library/Application Support/Analiz Bul}"
SRC="$DIR/research-tracker"
LOG="$DIR/son-tarama.txt"

finish() { echo; read -r -p "Kapatmak için Enter'a basın. " _; exit "$1"; }
fail()   { echo; echo "❌ $1"; finish 1; }

echo "🔬 Analiz Bul — fiyat tarama"; echo
xcode-select -p >/dev/null 2>&1 || { xcode-select --install; fail "Apple geliştirici araçları gerekli. Açılan pencereden kurup tekrar deneyin."; }
mkdir -p "$DIR" || fail "Klasör oluşturulamadı: $DIR"

echo "Hazırlanıyor..."
if [ ! -d "$SRC/.git" ]; then
  git clone -q "$REPO" "$SRC" || fail "Depo indirilemedi. İnternet bağlantınızı kontrol edin."
fi
cd "$SRC" || fail "Klasör açılamadı."
{ git fetch -q origin && git checkout -q main && git reset -q --hard origin/main; } || fail "Depo güncellenemedi."
git config user.name "Analiz Bul (Mac)"
git config user.email "analizbul@localhost"

if [ ! -x "$DIR/venv/bin/python" ]; then
  python3 -m venv "$DIR/venv" || fail "Python ortamı kurulamadı."
fi
"$DIR/venv/bin/python" -m pip install -q --disable-pip-version-check -r requirements.txt || fail "Gerekli paketler kurulamadı."

echo
echo "  Enter : son taramada okunamayan merkezler"
echo "  t     : tüm merkezler"
echo "  ID    : tek merkez (örnek: aku_tuam)"
read -r -p "Seçiminiz: " choice
case "$choice" in
  "")  choice="--failed" ;;
  t|T) choice="" ;;
esac

echo; echo "Taranıyor, birkaç dakika sürebilir..."
# shellcheck disable=SC2086
if SCAN_SOURCE=mac "$DIR/venv/bin/python" staging_ops.py scan $choice >"$LOG" 2>&1; then
  sed -n -e '/^✅ Staging/,$p' -e '/^✅ Okunamayan/p' "$LOG"
  echo; echo "Değişiklikleri inceleyip yayınlayın:"
  echo "https://sametabbak.github.io/research-tracker/"
  finish 0
fi
tail -15 "$LOG"
if grep -qiE "authentication|could not read username|permission|403" "$LOG"; then
  fail "GitHub'a yazılamadı. Bu Mac'te GitHub'a giriş yapılmış olmalı (ör. GitHub Desktop)."
fi
fail "Tarama tamamlanamadı. Ayrıntı: $LOG"
