// MainActivity.kt（差し替えでOK）
package com.example.polar

import android.Manifest
import android.os.Build
import android.os.Bundle
import android.speech.tts.TextToSpeech
import android.util.Log
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.foundation.layout.*
import androidx.compose.material3.Button
import androidx.compose.material3.Text
import androidx.compose.runtime.*
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import com.polar.androidcommunications.api.ble.model.DisInfo
import kotlinx.coroutines.delay
import java.util.Locale
import com.polar.sdk.api.PolarBleApi
import com.polar.sdk.api.PolarBleApi.PolarBleSdkFeature
import com.polar.sdk.api.PolarBleApiCallback
import com.polar.sdk.api.PolarBleApiDefaultImpl
import com.polar.sdk.api.model.PolarDeviceInfo        // ← model パッケージ！
import com.polar.sdk.api.model.PolarHealthThermometerData
import com.polar.sdk.api.model.PolarHrData            // ← model パッケージ！
import io.reactivex.rxjava3.android.schedulers.AndroidSchedulers
import io.reactivex.rxjava3.disposables.CompositeDisposable
import io.reactivex.rxjava3.disposables.Disposable

class MainActivity : ComponentActivity() {

    private lateinit var api: PolarBleApi
    private val disposables = CompositeDisposable()
    private var hrDisposable: Disposable? = null
    private lateinit var tts: TextToSpeech

    // あなたのH10のIDに置き換え
    private val deviceId = "E3606A21"

    private val requestBtPermissions = registerForActivityResult(
        ActivityResultContracts.RequestMultiplePermissions()
    ) { /* no-op */ }

    private fun ensureBtPermissions() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
            requestBtPermissions.launch(arrayOf(
                Manifest.permission.BLUETOOTH_SCAN,
                Manifest.permission.BLUETOOTH_CONNECT
            ))
        } else if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
            requestBtPermissions.launch(arrayOf(Manifest.permission.ACCESS_FINE_LOCATION))
        } else {
            requestBtPermissions.launch(arrayOf(Manifest.permission.ACCESS_COARSE_LOCATION))
        }
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)

        // TTS初期化
        tts = TextToSpeech(this) { status ->
            if (status == TextToSpeech.SUCCESS) {
                tts.language = Locale.JAPANESE
            }
        }

        api = PolarBleApiDefaultImpl.defaultImplementation(
            applicationContext,
            setOf(
                PolarBleSdkFeature.FEATURE_HR,
                PolarBleSdkFeature.FEATURE_POLAR_ONLINE_STREAMING,
                PolarBleSdkFeature.FEATURE_DEVICE_INFO
            )
        )

        api.setApiCallback(object : PolarBleApiCallback() {
            override fun blePowerStateChanged(powered: Boolean) {
                Log.d("Polar", "BLE power: $powered")
            }
            override fun deviceConnected(polarDeviceInfo: PolarDeviceInfo) {
                Log.d("Polar", "CONNECTED: ${polarDeviceInfo.deviceId}")
            }
            override fun deviceConnecting(polarDeviceInfo: PolarDeviceInfo) {
                Log.d("Polar", "CONNECTING: ${polarDeviceInfo.deviceId}")
            }
            override fun deviceDisconnected(polarDeviceInfo: PolarDeviceInfo) {
                Log.d("Polar", "DISCONNECTED: ${polarDeviceInfo.deviceId}")
            }
            // ※ hrBroadcastReceived ではなく hrNotificationReceived か、
            //  もしくは startHrStreaming() を使うのが推奨（今回は後者で取得）
            // override fun hrNotificationReceived(identifier: String, data: PolarHrData.PolarHrSample) { ... }
            override fun disInformationReceived(identifier: String, disInfo: DisInfo) {}
            override fun htsNotificationReceived(identifier: String, data: PolarHealthThermometerData){}
        })

        setContent {
            var hr by remember { mutableStateOf<Int?>(null) }
            var connecting by remember { mutableStateOf(false) }
            var connected by remember { mutableStateOf(false) }
            var errorText by remember { mutableStateOf<String?>(null) }
            var selectedPattern by remember { mutableStateOf<Int?>(null) }
            var isReading by remember { mutableStateOf(false) }

            // 読み上げロジック
            fun speak(hr: Int, pattern: Int) {
                val text = when(pattern) {
                    1 -> "今の心拍数は${hr}です"
                    2 -> "今の心拍数は${hr - 10}です"
                    3 -> "今の心拍数は${hr + 10}です"
                    4 -> "目標心拍まであと${178 - hr}です"
                    5 -> "目標心拍まであと${178 - (hr + 10)}です"
                    6 -> "目標心拍まであと${178 - (hr - 10)}です"
                    else -> ""
                }
                if (text.isNotEmpty()) {
                    tts.speak(text, TextToSpeech.QUEUE_FLUSH, null, null)
                }
            }

            fun start() {
                ensureBtPermissions()
                errorText = null
                connecting = true
                try {
                    api.connectToDevice(deviceId)  // 接続要求（API定義） :contentReference[oaicite:3]{index=3}
                } catch (e: Exception) {
                    connecting = false
                    errorText = e.message
                    return
                }

                // 接続完了を待ってからHRストリーム開始（Completable → Flowable）
                val d = api.waitForConnection(deviceId)               // Completable :contentReference[oaicite:4]{index=4}
                    .andThen(api.startHrStreaming(deviceId))          // Flowable<PolarHrData> :contentReference[oaicite:5]{index=5}
                    .observeOn(AndroidSchedulers.mainThread())
                    .subscribe(
                        { data: PolarHrData ->
                            val latest = data.samples.lastOrNull()?.hr
                            if (latest != null) {
                                hr = latest
                                connected = true
                                connecting = false
                            }
                        },
                        { t -> errorText = t.message; connecting = false; connected = false }
                    )
                hrDisposable = d
                disposables.add(d)
            }

            fun stop() {
                // HRストリームの購読を止める（Flowable側）
                hrDisposable?.dispose()

                // デバイス側のHR測定を停止（Completableなのでsubscribeできる）
                api.stopHrStreaming(deviceId)
                    .observeOn(AndroidSchedulers.mainThread())
                    .subscribe(
                        { /* onComplete: 何もしない */ },
                        { /* onError  : ログに出すなど */ }
                    )
                    .let { disposables.add(it) }  // Disposable を管理

                // 接続解除は Unit 戻り値。subscribe しない。
                api.disconnectFromDevice(deviceId)

                // UI状態クリア
                // （ここはお好みで、stopHrStreamingの完了後に更新したいならonComplete内でやってもOK）
                hr = null
                connected = false
                connecting = false
            }

            // 5秒タイマー（読み上げセッション中のみ動作）
            LaunchedEffect(isReading, connected) {
                while (isReading && connected) {
                    val currentHr = hr
                    val pattern = selectedPattern
                    if (currentHr != null && pattern != null) {
                        speak(currentHr, pattern)
                    }
                    delay(5000)
                }
            }

            // 接続切断の監視
            LaunchedEffect(connected) {
                if (!connected && isReading) {
                    // 接続が切れたら読み上げ終了メッセージ
                    tts.speak("接続が切れました", TextToSpeech.QUEUE_FLUSH, null, null)
                    isReading = false
                    selectedPattern = null
                }
            }

            Box(
                modifier = Modifier.fillMaxSize(),
                contentAlignment = Alignment.Center
            ) {
                // 心拍数を画面いっぱいに表示（パターン選択後のみ）
                val currentHr = hr
                if (connected && currentHr != null && selectedPattern != null) {
                    val displayHr = when(selectedPattern) {
                        1 -> currentHr
                        2 -> currentHr - 10
                        3 -> currentHr + 10
                        4 -> currentHr
                        5 -> currentHr + 10
                        6 -> currentHr - 10
                        else -> currentHr
                    }
                    Text(
                        text = "$displayHr",
                        fontSize = 200.sp,
                        fontWeight = FontWeight.Bold
                    )
                } else {
                    // 未接続時・接続中・エラー時のメッセージ
                    Text(
                        text = when {
                            errorText != null -> "エラー: $errorText"
                            connecting -> "接続中..."
                            connected -> "数字を選択してください"
                            else -> "未接続です"
                        },
                        fontSize = 24.sp
                    )
                }

                // ボタンを画面下部に配置
                Row(
                    modifier = Modifier
                        .align(Alignment.BottomCenter)
                        .padding(24.dp),
                    horizontalArrangement = Arrangement.spacedBy(12.dp)
                ) {
                    if (!connected) {
                        // 未接続時: 接続開始・切断ボタン
                        Button(onClick = { start() }, enabled = !connecting && !connected) { Text("接続開始") }
                        Button(onClick = { stop() }, enabled = connected || connecting) { Text("切断") }
                    } else if (!isReading) {
                        // 接続済み & 読み上げ未開始: パターン選択ボタン（1-6）
                        Button(onClick = { selectedPattern = 1; isReading = true }) { Text("1") }
                        Button(onClick = { selectedPattern = 2; isReading = true }) { Text("2") }
                        Button(onClick = { selectedPattern = 3; isReading = true }) { Text("3") }
                        Button(onClick = { selectedPattern = 4; isReading = true }) { Text("4") }
                        Button(onClick = { selectedPattern = 5; isReading = true }) { Text("5") }
                        Button(onClick = { selectedPattern = 6; isReading = true }) { Text("6") }
                    } else {
                        // 読み上げ中: 終了ボタン
                        Button(onClick = {
                            isReading = false
                            selectedPattern = null
                            tts.stop()
                        }) {
                            Text("終了")
                        }
                    }
                }
            }
        }
    }

    override fun onDestroy() {
        super.onDestroy()
        disposables.clear()
        api.shutDown() // リソース解放（APIに明記） :contentReference[oaicite:7]{index=7}

        // TTS破棄
        if (::tts.isInitialized) {
            tts.stop()
            tts.shutdown()
        }
    }
}
