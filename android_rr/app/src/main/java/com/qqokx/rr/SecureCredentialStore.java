package com.qqokx.rr;

import android.content.Context;
import android.content.SharedPreferences;
import android.security.keystore.KeyGenParameterSpec;
import android.security.keystore.KeyProperties;
import android.util.Base64;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.util.UUID;
import javax.crypto.Cipher;
import javax.crypto.KeyGenerator;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import org.json.JSONArray;
import org.json.JSONObject;

/** Keystore-encrypted named OKX credential profiles. */
final class SecureCredentialStore {
    private static final String ALIAS = "qqokx_native_api_credentials_v1";
    private final SharedPreferences prefs;
    SecureCredentialStore(Context c) { prefs = c.getSharedPreferences("native_okx_credentials", Context.MODE_PRIVATE); }
    private SecretKey key(boolean create) throws Exception {
        KeyStore ks = KeyStore.getInstance("AndroidKeyStore"); ks.load(null);
        if (ks.containsAlias(ALIAS)) return (SecretKey) ks.getKey(ALIAS, null);
        if (!create) return null;
        KeyGenerator g = KeyGenerator.getInstance(KeyProperties.KEY_ALGORITHM_AES, "AndroidKeyStore");
        g.init(new KeyGenParameterSpec.Builder(ALIAS, KeyProperties.PURPOSE_ENCRYPT | KeyProperties.PURPOSE_DECRYPT)
            .setBlockModes(KeyProperties.BLOCK_MODE_GCM).setEncryptionPaddings(KeyProperties.ENCRYPTION_PADDING_NONE).build());
        return g.generateKey();
    }
    private JSONObject decrypt(String iv, String data) throws Exception {
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.DECRYPT_MODE, key(false),
            new GCMParameterSpec(128, Base64.decode(iv, Base64.NO_WRAP)));
        byte[] plaintext = cipher.doFinal(Base64.decode(data, Base64.NO_WRAP));
        return new JSONObject(new String(plaintext, StandardCharsets.UTF_8));
    }
    private String[] encrypted(JSONObject value) throws Exception {
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.ENCRYPT_MODE, key(true));
        String iv = Base64.encodeToString(cipher.getIV(), Base64.NO_WRAP);
        byte[] plaintext = value.toString().getBytes(StandardCharsets.UTF_8);
        String data = Base64.encodeToString(cipher.doFinal(plaintext), Base64.NO_WRAP);
        return new String[] {iv, data};
    }
    private void migrate() throws Exception {
        if (prefs.contains("iv") && prefs.contains("data") && !prefs.contains("profiles")) {
            // Validate the legacy ciphertext before moving its bytes to the profile slot.
            decrypt(prefs.getString("iv", null), prefs.getString("data", null));
            String id = UUID.randomUUID().toString();
            JSONArray list = new JSONArray().put(new JSONObject().put("id", id).put("name", "默认账户"));
            boolean saved = prefs.edit()
                .putString("profile." + id + ".iv", prefs.getString("iv", null))
                .putString("profile." + id + ".data", prefs.getString("data", null))
                .putString("profiles", list.toString()).putString("active", id)
                .remove("iv").remove("data").commit();
            if (!saved) throw new IllegalStateException("凭据迁移失败");
        }
    }
    synchronized JSONArray profiles() throws Exception {
        migrate();
        return new JSONArray(prefs.getString("profiles", "[]"));
    }
    synchronized String activeId() throws Exception {
        migrate();
        return prefs.getString("active", null);
    }
    synchronized JSONObject read() throws Exception {
        String id = activeId();
        return id == null ? null : read(id);
    }
    synchronized JSONObject read(String id) throws Exception {
        migrate();
        String iv = prefs.getString("profile." + id + ".iv", null);
        String data = prefs.getString("profile." + id + ".data", null);
        return iv == null || data == null ? null : decrypt(iv, data);
    }
    synchronized String activeName() throws Exception { return name(activeId()); }
    synchronized String name(String id) throws Exception {
        JSONArray allProfiles = profiles();
        for (int i = 0; i < allProfiles.length(); i++) {
            JSONObject profile = allProfiles.getJSONObject(i);
            if (profile.getString("id").equals(id)) return profile.getString("name");
        }
        return "未配置";
    }
    synchronized String save(String name,String apiKey,String secret,String passphrase,String id) throws Exception {
        migrate();
        if (name == null || name.trim().isEmpty() || name.length() > 40)
            throw new IllegalArgumentException("账户名称须为 1 到 40 个字符");
        JSONArray allProfiles = profiles();
        String target = id;
        boolean found = id == null;
        for (int i = 0; i < allProfiles.length(); i++) {
            JSONObject profile = allProfiles.getJSONObject(i);
            String existingId = profile.getString("id");
            String existingName = profile.getString("name");
            if (id != null && id.equals(existingId)) {
                profile.put("name", name);
                found = true;
            } else if (name.equalsIgnoreCase(existingName)) {
                throw new IllegalArgumentException("账户名称已存在");
            }
        }
        if (!found) throw new IllegalArgumentException("账户不存在");
        if (target == null) {
            target = UUID.randomUUID().toString();
            allProfiles.put(new JSONObject().put("id", target).put("name", name));
        }
        String[] ciphertext = encrypted(new JSONObject().put("key", apiKey).put("secret", secret).put("passphrase", passphrase));
        SharedPreferences.Editor editor = prefs.edit()
            .putString("profile." + target + ".iv", ciphertext[0])
            .putString("profile." + target + ".data", ciphertext[1])
            .putString("profiles", allProfiles.toString());
        if (id == null) editor.putString("active", target);
        if (!editor.commit()) throw new IllegalStateException("无法保存账户列表");
        return target;
    }
    synchronized void select(String id) throws Exception {
        name(id);
        if (read(id) == null) throw new IllegalArgumentException("账户凭据不可用");
        if (!prefs.edit().putString("active", id).commit()) throw new IllegalStateException("无法切换账户");
    }
    synchronized void remove(String id) throws Exception {
        JSONArray allProfiles = profiles();
        JSONArray remaining = new JSONArray();
        boolean found = false;
        for (int i = 0; i < allProfiles.length(); i++) {
            JSONObject profile = allProfiles.getJSONObject(i);
            if (id.equals(profile.getString("id"))) found = true;
            else remaining.put(profile);
        }
        if (!found) return;
        SharedPreferences.Editor editor = prefs.edit()
            .remove("profile." + id + ".iv").remove("profile." + id + ".data")
            .putString("profiles", remaining.toString());
        if (id.equals(prefs.getString("active", null))) editor.remove("active");
        if (!editor.commit()) throw new IllegalStateException("无法删除账户");
    }
}
