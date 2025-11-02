import os
import sys
import subprocess
import json
import time
import requests
from pathlib import Path
from dotenv import load_dotenv
from mutagen.flac import FLAC, Picture
import musicbrainzngs
from concurrent.futures import ThreadPoolExecutor, as_completed
import threading

# Carrega variáveis de ambiente
load_dotenv()

# Configurações
ACOUSTID_API_KEY = os.getenv('ACOUSTID_API_KEY')
MB_APP_NAME = os.getenv('MB_APP_NAME', 'FLACTagger')
MB_APP_VERSION = os.getenv('MB_APP_VERSION', '1.0')
MB_CONTACT = os.getenv('MB_CONTACT', 'user@example.com')

# Configura MusicBrainz
musicbrainzngs.set_useragent(MB_APP_NAME, MB_APP_VERSION, MB_CONTACT)
musicbrainzngs.set_rate_limit(False)

# Locks para rate limiting por API
api_locks = {
    'acoustid': threading.Semaphore(5),  # Reduzido para 5 req simultâneas
    'musicbrainz': threading.Semaphore(5),
    'coverart': threading.Semaphore(8),
    'lrclib': threading.Semaphore(8)
}

print_lock = threading.Lock()

# Contadores thread-safe
class Counter:
    def __init__(self):
        self.value = 0
        self.lock = threading.Lock()
    
    def increment(self):
        with self.lock:
            self.value += 1
            return self.value

success_counter = Counter()
failed_counter = Counter()


def safe_print(*args, **kwargs):
    """Print thread-safe"""
    with print_lock:
        print(*args, **kwargs)


def generate_fingerprint(file_path):
    """Gera fingerprint usando fpcalc"""
    try:
        result = subprocess.run(
            ['fpcalc', '-json', str(file_path)],
            capture_output=True,
            text=True,
            timeout=30
        )
        if result.returncode == 0:
            data = json.loads(result.stdout)
            return data.get('fingerprint'), data.get('duration')
        return None, None
    except Exception:
        return None, None


def identify_track(fingerprint, duration, index, total):
    """Identifica música com retry infinito até conseguir"""
    if not ACOUSTID_API_KEY:
        return None
    
    attempt = 0
    while True:
        attempt += 1
        with api_locks['acoustid']:
            try:
                url = 'https://api.acoustid.org/v2/lookup'
                params = {
                    'client': ACOUSTID_API_KEY,
                    'fingerprint': fingerprint,
                    'duration': int(duration),
                    'meta': 'recordings releasegroups'
                }
                
                response = requests.get(url, params=params, timeout=15)
                response.raise_for_status()
                data = response.json()
                
                if data['status'] == 'ok' and data.get('results'):
                    best_result = max(data['results'], key=lambda x: x.get('score', 0))
                    if best_result.get('recordings'):
                        return best_result['recordings'][0]
                
                # Se não encontrou, não adianta tentar de novo
                return None
                
            except Exception as e:
                wait_time = min(attempt * 2, 10)  # Max 10s de espera
                safe_print(f"[{index}/{total}]    ⚠️  AcoustID erro (tentativa {attempt}), aguardando {wait_time}s...")
                time.sleep(wait_time)


def get_musicbrainz_metadata(recording_id, index, total):
    """Busca metadados com retry infinito até conseguir"""
    attempt = 0
    while True:
        attempt += 1
        with api_locks['musicbrainz']:
            try:
                result = musicbrainzngs.get_recording_by_id(
                    recording_id,
                    includes=['artists', 'releases', 'isrcs', 'tags', 'artist-credits']
                )
                return result['recording']
            except musicbrainzngs.ResponseError as e:
                # Erro 404 ou similar, não adianta tentar de novo
                safe_print(f"[{index}/{total}]    ❌ MusicBrainz erro fatal: {e}")
                return None
            except Exception as e:
                wait_time = min(attempt * 2, 15)  # Max 15s de espera
                safe_print(f"[{index}/{total}]    ⚠️  MusicBrainz erro (tentativa {attempt}), aguardando {wait_time}s...")
                time.sleep(wait_time)


def get_release_detail(release_id, recording_id, index, total):
    """Busca detalhes do release com retry persistente"""
    attempt = 0
    while True:
        attempt += 1
        with api_locks['musicbrainz']:
            try:
                release_detail = musicbrainzngs.get_release_by_id(
                    release_id,
                    includes=['recordings']
                )
                if release_detail.get('release', {}).get('medium-list'):
                    for medium in release_detail['release']['medium-list']:
                        for track in medium.get('track-list', []):
                            if track['recording']['id'] == recording_id:
                                return track.get('position')
                return None
            except musicbrainzngs.ResponseError:
                return None
            except Exception as e:
                if attempt >= 5:  # Desiste após 5 tentativas (track number não é crítico)
                    return None
                wait_time = min(attempt * 2, 10)
                time.sleep(wait_time)


def download_cover_art(release_id, index, total):
    """Baixa capa com retry persistente"""
    attempt = 0
    while True:
        attempt += 1
        with api_locks['coverart']:
            try:
                url = f'https://coverartarchive.org/release/{release_id}/front'
                response = requests.get(url, timeout=15, allow_redirects=True)
                if response.status_code == 200:
                    return response.content
                elif response.status_code == 404:
                    # Capa não existe, não adianta tentar
                    return None
                else:
                    raise Exception(f"HTTP {response.status_code}")
            except Exception as e:
                if attempt >= 5:  # Desiste após 5 tentativas (capa não é crítica)
                    safe_print(f"[{index}/{total}]    ⚠️  Capa não disponível após {attempt} tentativas")
                    return None
                wait_time = min(attempt, 5)
                time.sleep(wait_time)


def get_lrclib_lyrics(artist, title, album, duration, index, total):
    """Busca letras com retry persistente"""
    if not all([artist, title, album, duration]):
        return None, None
    
    attempt = 0
    while True:
        attempt += 1
        with api_locks['lrclib']:
            try:
                url = 'https://lrclib.net/api/get'
                params = {
                    'artist_name': artist,
                    'track_name': title,
                    'album_name': album,
                    'duration': int(duration)
                }
                
                response = requests.get(url, params=params, timeout=15)
                
                if response.status_code == 200:
                    data = response.json()
                    if data.get('instrumental', False):
                        return None, None
                    return data.get('syncedLyrics'), data.get('plainLyrics')
                elif response.status_code == 404:
                    # Letras não existem, não adianta tentar
                    return None, None
                else:
                    raise Exception(f"HTTP {response.status_code}")
            except Exception as e:
                if attempt >= 5:  # Desiste após 5 tentativas (letras não são críticas)
                    return None, None
                wait_time = min(attempt, 5)
                time.sleep(wait_time)


def create_simple_lrc(plain_lyrics, duration):
    """Cria LRC simples"""
    if not plain_lyrics or not duration:
        return None
    
    lines = [line.strip() for line in plain_lyrics.split('\n') if line.strip()]
    if not lines:
        return None
    
    time_per_line = duration / len(lines)
    lrc_lines = []
    
    for i, line in enumerate(lines):
        timestamp = i * time_per_line
        minutes = int(timestamp // 60)
        seconds = timestamp % 60
        lrc_lines.append(f"[{minutes:02d}:{seconds:05.2f}]{line}")
    
    return '\n'.join(lrc_lines)


def embed_tags(file_path, metadata, cover_data=None, lyrics=None):
    """Embute tags no FLAC com retry em caso de erro de permissão"""
    max_attempts = 3
    for attempt in range(max_attempts):
        try:
            audio = FLAC(file_path)
            audio.clear()
            
            if metadata.get('title'):
                audio['TITLE'] = metadata['title']
            if metadata.get('artist'):
                audio['ARTIST'] = metadata['artist']
            if metadata.get('album'):
                audio['ALBUM'] = metadata['album']
            if metadata.get('date'):
                audio['DATE'] = metadata['date']
            if metadata.get('tracknumber'):
                audio['TRACKNUMBER'] = str(metadata['tracknumber'])
            if metadata.get('isrc'):
                audio['ISRC'] = metadata['isrc']
            if metadata.get('genre'):
                audio['GENRE'] = metadata['genre']
            if metadata.get('albumartist'):
                audio['ALBUMARTIST'] = metadata['albumartist']
            
            if lyrics:
                audio['LYRICS'] = lyrics
            
            if cover_data:
                picture = Picture()
                picture.type = 3
                picture.mime = 'image/jpeg'
                picture.desc = 'Cover'
                picture.data = cover_data
                audio.clear_pictures()
                audio.add_picture(picture)
            
            audio.save()
            return True
        except PermissionError:
            if attempt < max_attempts - 1:
                time.sleep(1)
            else:
                return False
        except Exception:
            return False
    return False


def process_flac_file(file_path, index, total):
    """Processa um arquivo FLAC (thread) - NUNCA desiste"""
    safe_print(f"[{index}/{total}] 🎵 {file_path.name}")
    
    # 1. Fingerprint
    fingerprint, duration = generate_fingerprint(file_path)
    if not fingerprint:
        safe_print(f"[{index}/{total}]    ❌ Erro ao gerar fingerprint")
        failed_counter.increment()
        return False
    
    # 2. Identifica (retry infinito)
    recording = identify_track(fingerprint, duration, index, total)
    if not recording:
        safe_print(f"[{index}/{total}]    ❌ Não identificada pelo AcoustID")
        failed_counter.increment()
        return False
    
    recording_id = recording.get('id')
    safe_print(f"[{index}/{total}]    ✓ {recording.get('title', 'Unknown')}")
    
    # 3. Metadados (retry infinito)
    mb_data = get_musicbrainz_metadata(recording_id, index, total)
    if not mb_data:
        safe_print(f"[{index}/{total}]    ❌ Erro fatal ao buscar metadados")
        failed_counter.increment()
        return False
    
    metadata = {
        'title': mb_data.get('title'),
        'artist': None,
        'album': None,
        'date': None,
        'tracknumber': None,
        'isrc': None,
        'genre': None,
        'albumartist': None
    }
    
    if mb_data.get('artist-credit'):
        metadata['artist'] = mb_data['artist-credit'][0]['artist']['name']
    
    if mb_data.get('isrc-list'):
        metadata['isrc'] = mb_data['isrc-list'][0]
    
    if mb_data.get('tag-list'):
        metadata['genre'] = mb_data['tag-list'][0]['name']
    
    release_id = None
    if mb_data.get('release-list'):
        release = mb_data['release-list'][0]
        metadata['album'] = release.get('title')
        metadata['date'] = release.get('date', '').split('-')[0]
        release_id = release.get('id')
        
        if release.get('artist-credit'):
            metadata['albumartist'] = release['artist-credit'][0]['artist']['name']
        
        # Track number (com retry)
        track_num = get_release_detail(release_id, recording_id, index, total)
        if track_num:
            metadata['tracknumber'] = track_num
    
    # 4. Capa (com retry, mas não crítico)
    cover_data = None
    if release_id:
        cover_data = download_cover_art(release_id, index, total)
        if cover_data:
            safe_print(f"[{index}/{total}]    ✓ Capa baixada")
    
    # 5. Letras (com retry, mas não crítico)
    lyrics = None
    synced_lyrics, plain_lyrics = get_lrclib_lyrics(
        metadata['artist'], 
        metadata['title'], 
        metadata['album'],
        duration,
        index,
        total
    )
    
    if synced_lyrics:
        lyrics = synced_lyrics
        safe_print(f"[{index}/{total}]    ✓ Letras sincronizadas")
    elif plain_lyrics:
        lyrics = create_simple_lrc(plain_lyrics, duration)
        safe_print(f"[{index}/{total}]    ✓ Letras LRC")
    
    # 6. Embute (com retry)
    if embed_tags(file_path, metadata, cover_data, lyrics):
        safe_print(f"[{index}/{total}]    ✅ Sucesso!")
        success_counter.increment()
        return True
    else:
        safe_print(f"[{index}/{total}]    ❌ Erro ao salvar arquivo")
        failed_counter.increment()
        return False


def scan_directory_parallel(directory, max_workers=8):
    """Processa em paralelo"""
    directory = Path(directory)
    
    if not directory.exists():
        print(f"❌ Diretório não encontrado")
        return
    
    flac_files = list(directory.rglob('*.flac'))
    total = len(flac_files)
    
    print(f"\n🔍 {total} arquivos FLAC")
    print(f"🚀 {max_workers} threads paralelas")
    print("=" * 60)
    
    start_time = time.time()
    
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = {
            executor.submit(process_flac_file, fp, i, total): fp 
            for i, fp in enumerate(flac_files, 1)
        }
        
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                safe_print(f"❌ Erro na thread: {e}")
    
    elapsed = time.time() - start_time
    
    print("\n" + "=" * 60)
    print(f"✅ Concluído em {elapsed:.1f}s")
    print(f"   Sucesso: {success_counter.value}")
    print(f"   Falhas: {failed_counter.value}")
    print(f"   Total: {total}")
    if elapsed > 0:
        print(f"   Velocidade: {total/elapsed:.1f} músicas/segundo")


def main():
    if len(sys.argv) < 2:
        print("Uso: python tagger_fast.py <diretório> [threads]")
        print('Exemplo: python tagger_fast.py "C:/Musica" 6')
        sys.exit(1)
    
    if not ACOUSTID_API_KEY:
        print("❌ ACOUSTID_API_KEY obrigatória")
        sys.exit(1)
    
    directory = sys.argv[1]
    max_workers = int(sys.argv[2]) if len(sys.argv) > 2 else 6
    
    scan_directory_parallel(directory, max_workers)


if __name__ == '__main__':
    main()
