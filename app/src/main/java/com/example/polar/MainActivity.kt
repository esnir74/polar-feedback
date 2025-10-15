// MainActivity.kt（差し替えでOK）
package com.example.polar

import android.Manifest
import android.os.Build
import android.os.Bundle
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
import androidx.compose.ui.unit.dp
import com.polar.androidcommunications.api.ble.model.DisInfo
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


            Box(
                modifier = Modifier.fillMaxSize().padding(24.dp),
                contentAlignment = Alignment.Center
            ) {
                Column(horizontalAlignment = Alignment.CenterHorizontally, verticalArrangement = Arrangement.spacedBy(16.dp)) {
                    Text(
                        text = when {
                            errorText != null -> "エラー: $errorText"
                            connecting -> "接続中..."
                            connected -> "現在の心拍: ${hr ?: "-"} bpm"
                            else -> "未接続です"
                        }
                    )
                    Row(horizontalArrangement = Arrangement.spacedBy(12.dp)) {
                        Button(onClick = { start() }, enabled = !connecting) { Text("接続開始") }
                        Button(onClick = { stop() }, enabled = connected || connecting) { Text("切断") }
                    }
                }
            }
        }
    }

    override fun onDestroy() {
        super.onDestroy()
        disposables.clear()
        api.shutDown() // リソース解放（APIに明記） :contentReference[oaicite:7]{index=7}
    }
}
