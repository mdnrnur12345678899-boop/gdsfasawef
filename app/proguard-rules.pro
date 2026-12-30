# ProGuard / R8 optimization and obfuscation rules for single-dex release build

# Keep WebView JavaScript interfaces
-keepclassmembers class * {
    @android.webkit.JavascriptInterface <methods>;
}

# Keep annotated members
-keepattributes *Annotation*
-keep @androidx.annotation.Keep class * { *; }
-keepclassmembers class * {
    @androidx.annotation.Keep <fields>;
    @androidx.annotation.Keep <methods>;
}

# Retain minimal signature attributes for generic types
-keepattributes Signature
-keepattributes InnerClasses
-keepattributes EnclosingMethod

# Aggressive R8 optimization, shrinking, and obfuscation (produces single compact DEX)
-allowaccessmodification
-repackageclasses 'x'
-renamesourcefileattribute s
-overloadaggressively

# Strip debug/verbose logs from release DEX
-assumenosideeffects class android.util.Log {
    public static int v(...);
    public static int d(...);
    public static int i(...);
    public static int w(...);
}

# Keep Application class name for manifest entry
-keep class com.example.App { *; }

# Keep AndroidViewModel reflection constructor used by by viewModels()
-keepclassmembers class * extends androidx.lifecycle.AndroidViewModel {
    public <init>(android.app.Application);
}

# Suppress harmless warnings for optional third-party references
-dontwarn okhttp3.**
-dontwarn retrofit2.**
-dontwarn sun.misc.**
-dontwarn java.lang.invoke.*
