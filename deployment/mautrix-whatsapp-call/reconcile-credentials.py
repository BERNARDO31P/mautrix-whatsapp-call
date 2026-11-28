"""Reconcile existing credential values before creating missing files."""
import sys
import secrets
from pathlib import Path
from config_files import atomic_write,load

def plan_credentials(root,server):
    dest=root/"generated"
    if dest.is_symlink(): raise ValueError("generated directory is a symbolic link")
    if dest.exists() and not dest.is_dir(): raise ValueError("generated path is not a directory")
    def read_existing(path):
        if path.is_symlink() and path.parent == dest:
            raise ValueError(f"generated credential or configuration is a symbolic link: {path.name}")
        if not path.exists() and not path.is_symlink():
            return None
        if not path.is_file():
            raise ValueError(f"expected a regular credential or configuration file: {path.name}")
        return path.read_text()

    def yaml_at(path):
        content = read_existing(path)
        return load(content) if content is not None else {}

    def mapping_at(data, key):
        if key not in data:
            return {}
        value = data[key]
        if not isinstance(value, dict):
            raise ValueError(f"expected a credential configuration mapping: {key}")
        return value
    names=("as_token","hs_token","double_puppet_as_token","double_puppet_hs_token","livekit_secret","matrixrtc_store_passphrase")
    candidates={name:set() for name in names}
    def add(key,value):
        if value is None or value == "":
            return
        if not isinstance(value, str) or not value.strip() or any(c in value.strip() for c in "\r\n\x00"):
            raise ValueError(f"invalid surviving credential: {key}")
        candidates[key].add(value.strip())
    for key in names:
        add(key, read_existing(dest/key))
    for prefix,filename in [("","matrixrtc-registration.yaml"),("double_puppet_","matrixrtc-doublepuppet-registration.yaml")]:
        for path in [dest/filename,root.parent/"synapse"/filename]:
            reg=yaml_at(path)
            for key in ("as_token","hs_token"):
                add(prefix+key,reg.get(key))
    add("livekit_secret", mapping_at(yaml_at(dest/"livekit.yaml"), "keys").get("lk-matrixrtc"))
    saved_dp = read_existing(dest/"double_puppet_secret")
    if saved_dp is not None:
        saved_dp = saved_dp.strip()
        if not saved_dp.startswith("as_token:") or not saved_dp[9:].strip():
            raise ValueError("invalid surviving double_puppet_secret")
        add("double_puppet_as_token", saved_dp[9:])
    existing = mapping_at(yaml_at(root.parent/"mautrix-whatsapp/config.yaml"), "double_puppet")
    value = mapping_at(existing, "secrets").get(server)
    if isinstance(value, str) and value.startswith("as_token:"):
        if not value[9:].strip():
            raise ValueError("invalid surviving double-puppet appservice token")
        add("double_puppet_as_token", value[9:])
    for k, values in candidates.items():
        if len(values)>1: raise ValueError(f"conflicting surviving copies of {k}; existing credentials preserved")
    if not candidates["matrixrtc_store_passphrase"] and (any((root/"worker-state"/"identities").glob("*/crypto/*")) or any((root/"worker-state"/"identities").glob("*/matrixrtc-ready*")) or any((root/"worker-state"/"identities").glob("*/recovery-key.txt"))):
        raise ValueError("restore the existing matrixrtc_store_passphrase for the encrypted worker store")
    return candidates

def reconcile(root,server):
    dest=root/"generated"
    candidates=plan_credentials(root,server)
    dest.mkdir(mode=0o700,exist_ok=True)
    dest.chmod(0o700)
    for k,values in candidates.items():
        p=dest/k
        if p.is_file() and p.read_text().strip():
            p.chmod(0o600)
        else:
            value=next(iter(values),None) or secrets.token_hex(32 if k in ("livekit_secret","matrixrtc_store_passphrase") else 48)
            atomic_write(p,(value+"\n").encode())
if __name__=="__main__":
    reconcile(Path(sys.argv[1]),sys.argv[2])
