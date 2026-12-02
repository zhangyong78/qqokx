package com.qqokx.rr;

import android.content.Context;
import android.content.SharedPreferences;
import android.security.keystore.KeyGenParameterSpec;
import android.security.keystore.KeyProperties;
import android.util.Base64;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import javax.crypto.Cipher;
import javax.crypto.KeyGenerator;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import org.json.JSONObject;

/** Encrypted credential storage; AES key is hardware-backed where available and never exported. */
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
    synchronized void save(String apiKey, String secret, String passphrase) throws Exception {
        JSONObject j = new JSONObject().put("key", apiKey).put("secret", secret).put("passphrase", passphrase);
        Cipher c = Cipher.getInstance("AES/GCM/NoPadding"); c.init(Cipher.ENCRYPT_MODE, key(true));
        String iv = Base64.encodeToString(c.getIV(), Base64.NO_WRAP), data = Base64.encodeToString(c.doFinal(j.toString().getBytes(StandardCharsets.UTF_8)), Base64.NO_WRAP);
        if (!prefs.edit().putString("iv", iv).putString("data", data).commit()) {
            throw new IllegalStateException("无法持久化加密凭据");
        }
    }
    synchronized JSONObject read() throws Exception {
        String iv=prefs.getString("iv", null), data=prefs.getString("data", null); if(iv==null||data==null) return null;
        Cipher c=Cipher.getInstance("AES/GCM/NoPadding"); c.init(Cipher.DECRYPT_MODE,key(false),new GCMParameterSpec(128,Base64.decode(iv,Base64.NO_WRAP)));
        return new JSONObject(new String(c.doFinal(Base64.decode(data,Base64.NO_WRAP)),StandardCharsets.UTF_8));
    }
    synchronized void clear() { prefs.edit().clear().commit(); }
}
