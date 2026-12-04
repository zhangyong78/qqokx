package com.qqokx.rr;

import android.app.Activity;
import android.os.Build;
import android.os.Bundle;
import android.graphics.Color;
import android.view.View;
import android.view.Window;
import android.view.WindowManager;
import android.graphics.Rect;
import android.widget.LinearLayout;
import android.webkit.WebView;
import android.webkit.WebViewClient;
import android.webkit.JavascriptInterface;
import android.webkit.WebResourceRequest;
import android.net.Uri;
import android.webkit.WebResourceResponse;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLEncoder;
import java.util.HashMap;
import java.util.Map;
import javax.net.ssl.HttpsURLConnection;

/** Host for the bundled UI. Only reviewed app assets are allowed to access the native trading bridge. */
public final class MainActivity extends Activity {
    private NativeOkxClient trading;
    private WebView webView;
    @Override public void onCreate(Bundle state) {
        super.onCreate(state);
        Window w=getWindow();
        if(Build.VERSION.SDK_INT>=30) w.setDecorFitsSystemWindows(false);
        w.setSoftInputMode(WindowManager.LayoutParams.SOFT_INPUT_ADJUST_RESIZE);
        trading=new NativeOkxClient(this);
        LinearLayout root=new LinearLayout(this);root.setOrientation(LinearLayout.VERTICAL);root.setBackgroundColor(Color.rgb(16,21,28));
        WebView view=new WebView(this);webView=view;view.setBackgroundColor(Color.rgb(16,21,28));
        view.getSettings().setJavaScriptEnabled(true);
        view.getSettings().setAllowFileAccess(false);
        view.getSettings().setAllowContentAccess(false);
        view.getSettings().setAllowFileAccessFromFileURLs(false);
        view.getSettings().setAllowUniversalAccessFromFileURLs(false);
        view.getSettings().setDomStorageEnabled(true);
        view.getSettings().setJavaScriptCanOpenWindowsAutomatically(false);
        view.getSettings().setSupportMultipleWindows(false);
        view.addJavascriptInterface(trading,"AndroidTrading");
        view.addJavascriptInterface(new AppInfoBridge(),"AndroidAppInfo");
        view.setWebViewClient(new WebViewClient(){
            private boolean trusted(Uri u){return "https".equals(u.getScheme())&&"appassets.androidplatform.net".equals(u.getHost())&&u.getPort()==-1;}
            @Override public boolean shouldOverrideUrlLoading(WebView v, WebResourceRequest r){return !trusted(r.getUrl());}
            @Override public boolean shouldOverrideUrlLoading(WebView v,String url){try{return !trusted(Uri.parse(url));}catch(Exception e){return true;}}
            @Override public WebResourceResponse shouldInterceptRequest(WebView v,WebResourceRequest r){
                Uri u=r.getUrl();if(!trusted(u))return response(403,"text/plain","Blocked");
                String path=u.getPath();
                try{
                    if("GET".equals(r.getMethod())&&"/deribit/api/v2/public/get_volatility_index_data".equals(path)){
                        String currency=u.getQueryParameter("currency"),resolution=u.getQueryParameter("resolution"),start=u.getQueryParameter("start_timestamp"),end=u.getQueryParameter("end_timestamp");
                        if(!("BTC".equals(currency)||"ETH".equals(currency))||!("3600".equals(resolution)||"14400".equals(resolution)||"1D".equals(resolution))||start==null||end==null||!start.matches("\\d{10,14}")||!end.matches("\\d{10,14}"))return response(400,"application/json","{\"error\":{\"message\":\"Invalid DVOL query\"}}");
                        URL target=new URL("https://www.deribit.com/api/v2/public/get_volatility_index_data?currency="+URLEncoder.encode(currency,"UTF-8")+"&resolution="+URLEncoder.encode(resolution,"UTF-8")+"&start_timestamp="+start+"&end_timestamp="+end);
                        HttpsURLConnection c=(HttpsURLConnection)target.openConnection();c.setInstanceFollowRedirects(false);c.setConnectTimeout(10000);c.setReadTimeout(15000);c.setRequestMethod("GET");c.setRequestProperty("Accept","application/json");int code=c.getResponseCode();if(code>=300&&code<400){c.disconnect();return response(502,"application/json","{\"error\":{\"message\":\"Deribit redirect blocked\"}}");}InputStream body=code>=400?c.getErrorStream():c.getInputStream();if(body==null)body=new java.io.ByteArrayInputStream("{\"error\":{\"message\":\"Deribit request failed\"}}".getBytes(java.nio.charset.StandardCharsets.UTF_8));return new WebResourceResponse("application/json","UTF-8",code,"OK",corsHeaders(),body);
                    }
                    if("GET".equals(r.getMethod())&&path!=null&&path.matches("/api/v5/(market|public)/[a-z0-9-]+")){
                        URL target=new URL("https://www.okx.com"+path+(u.getEncodedQuery()==null?"":"?"+u.getEncodedQuery()));
                        HttpURLConnection c=(HttpURLConnection)target.openConnection();c.setInstanceFollowRedirects(false);c.setConnectTimeout(10000);c.setReadTimeout(10000);c.setRequestMethod("GET");c.setRequestProperty("Accept","application/json");int code=c.getResponseCode();if(code>=300&&code<400){c.disconnect();return response(502,"application/json","{\"code\":\"native_redirect_blocked\"}");}return new WebResourceResponse("application/json","UTF-8",code,"OK",corsHeaders(),c.getInputStream());
                    }
                    if("GET".equals(r.getMethod())&&path!=null){String asset=path.equals("/")||path.equals("/index.html")?"index.html":path.startsWith("/assets/")?path.substring(8):null;if(asset!=null&&!asset.contains("..")){InputStream in=getAssets().open(asset);String mime=asset.endsWith(".js")?"application/javascript":asset.endsWith(".css")?"text/css":asset.endsWith(".svg")?"image/svg+xml":"text/html";return new WebResourceResponse(mime,"UTF-8",200,"OK",corsHeaders(),in);}}
                }catch(Exception ignored){}
                return response(404,"text/plain","Not found");
            }
        });
        root.addView(view,new LinearLayout.LayoutParams(-1,0,1));
        root.setOnApplyWindowInsetsListener((v,insets)->{
            if(Build.VERSION.SDK_INT>=30){android.graphics.Insets bars=insets.getInsets(android.view.WindowInsets.Type.systemBars());android.graphics.Insets ime=insets.getInsets(android.view.WindowInsets.Type.ime());v.setPadding(bars.left,bars.top,bars.right,Math.max(bars.bottom,ime.bottom));}
            else {Rect r=new Rect();getWindow().getDecorView().getWindowVisibleDisplayFrame(r);v.setPadding(0,r.top,0,Math.max(0,getWindow().getDecorView().getRootView().getHeight()-r.bottom));}
            return insets;
        });
        setContentView(root);root.requestApplyInsets();
        view.loadUrl("https://appassets.androidplatform.net/index.html");
    }
    public void evaluateTradingCallback(String js){runOnUiThread(()->{if(webView!=null)webView.evaluateJavascript(js,null);});}
    @Override protected void onResume() {
        super.onResume();
        if (trading != null) trading.setForeground(true);
        evaluateTradingCallback("window.onBookForegroundChanged?.(true)");
    }

    @Override protected void onPause() {
        if (trading != null) trading.setForeground(false);
        evaluateTradingCallback("window.onBookForegroundChanged?.(false)");
        super.onPause();
    }

    @Override protected void onDestroy(){
        if(trading!=null)trading.close();
        if(webView!=null){webView.removeJavascriptInterface("AndroidTrading");webView.removeJavascriptInterface("AndroidAppInfo");webView.stopLoading();webView.destroy();webView=null;}
        super.onDestroy();
    }
    private static Map<String,String> corsHeaders(){Map<String,String> h=new HashMap<>();h.put("Access-Control-Allow-Origin","https://appassets.androidplatform.net");h.put("X-Content-Type-Options","nosniff");h.put("Content-Security-Policy","default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-src 'none'; object-src 'none'; base-uri 'none'; form-action 'none'");return h;}
    public final class AppInfoBridge {
        @JavascriptInterface public String getAppVersion(){
            try{return getPackageManager().getPackageInfo(getPackageName(),0).versionName;}
            catch(Exception e){return "";}
        }
    }
    private static WebResourceResponse response(int code,String mime,String body){return new WebResourceResponse(mime,"UTF-8",code,code==404?"Not Found":"Blocked",corsHeaders(),new java.io.ByteArrayInputStream(body.getBytes(java.nio.charset.StandardCharsets.UTF_8)));}
}
