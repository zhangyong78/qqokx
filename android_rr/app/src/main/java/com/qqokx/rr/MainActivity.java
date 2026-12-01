package com.qqokx.rr;

import android.app.Activity;
import android.os.Bundle;
import android.webkit.WebView;
import android.webkit.WebViewClient;
import android.webkit.WebChromeClient;
import android.graphics.Color;

public final class MainActivity extends Activity {
    @Override public void onCreate(Bundle state) {
        super.onCreate(state);
        WebView view = new WebView(this);
        view.setBackgroundColor(Color.rgb(16, 21, 28));
        view.setWebChromeClient(new WebChromeClient());
        view.setWebViewClient(new WebViewClient() {
            @Override public boolean shouldOverrideUrlLoading(WebView view, android.webkit.WebResourceRequest request) {
                // Keep the app on its bundled, reviewed page; API calls happen from its HTTPS fetch code.
                return !"file".equals(request.getUrl().getScheme()) ||
                    !"/android_asset/index.html".equals(request.getUrl().getPath());
            }
        });
        view.getSettings().setJavaScriptEnabled(true);
        view.getSettings().setAllowFileAccess(true);
        view.getSettings().setAllowContentAccess(false);
        // The only file URL is the bundled page. Remote navigation is blocked above.
        view.getSettings().setAllowUniversalAccessFromFileURLs(true);
        view.getSettings().setDomStorageEnabled(true);
        setContentView(view);
        view.loadUrl("file:///android_asset/index.html");
    }
}
