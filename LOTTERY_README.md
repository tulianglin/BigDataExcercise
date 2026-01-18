# 抽籤程式 (Lottery Drawing Program)

一個簡單實用的 Python 抽籤程式，支援手動輸入和檔案讀取兩種方式。

## 功能特色

- ✅ 手動輸入參與者名單
- ✅ 從文字檔讀取參與者名單
- ✅ 自訂中籤人數
- ✅ 支援重複抽籤模式
- ✅ 完整的中文介面
- ✅ 隨機公平抽選

## 使用方法

### 基本執行

```bash
python3 lottery_drawing.py
```

### 使用流程

1. **選擇輸入方式**
   - 選項 1：手動輸入參與者名單
   - 選項 2：從檔案讀取參與者名單

2. **輸入參與者**
   - 手動模式：逐行輸入名字，空白行結束
   - 檔案模式：指定檔案名稱（如 `participants_example.txt`）

3. **設定抽籤參數**
   - 設定要抽出的中籤人數
   - 選擇是否允許重複抽中

4. **查看結果**
   - 程式會顯示所有中籤者名單

## 使用範例

### 範例 1：從檔案抽籤

```bash
$ python3 lottery_drawing.py

請選擇輸入方式：
1. 手動輸入參與者名單
2. 從檔案讀取參與者名單

請輸入選項 (1 或 2): 2

請輸入檔案名稱: participants_example.txt

目前共有 10 位參與者
是否顯示所有參與者？(y/n): y

參與者名單：
1. 張三
2. 李四
3. 王五
...

請輸入要抽出的中籤人數: 3
是否允許重複抽中？(y/n，預設為 n): n

🎉 恭喜以下 3 位中籤者：

   1. 王五 ⭐
   2. 張三 ⭐
   3. 劉八 ⭐
```

### 範例 2：手動輸入

```bash
$ python3 lottery_drawing.py

請選擇輸入方式：
1. 手動輸入參與者名單
2. 從檔案讀取參與者名單

請輸入選項 (1 或 2): 1

請輸入參與者名單（每行一個名字，輸入空白行結束）：
參與者名字: Alice
已新增：Alice
參與者名字: Bob
已新增：Bob
參與者名字: Charlie
已新增：Charlie
參與者名字:

目前共有 3 位參與者
...
```

## 參與者名單檔案格式

參與者名單檔案應為純文字檔（.txt），每行一個名字：

```
張三
李四
王五
趙六
```

範例檔案：`participants_example.txt`

## 程式碼說明

### 主要類別：LotteryDrawing

- `add_participant(name)`: 新增參與者
- `load_from_file(filename)`: 從檔案載入名單
- `draw(num_winners, allow_duplicate)`: 執行抽籤
- `get_participants_count()`: 取得參與者總數
- `list_participants()`: 列出所有參與者

### 抽籤邏輯

- 使用 Python 的 `random` 模組確保隨機性
- 不允許重複時使用 `random.sample()`
- 允許重複時使用 `random.choices()`

## 注意事項

- 中籤人數不可超過參與者總數（不允許重複模式下）
- 檔案需使用 UTF-8 編碼
- 空白名字會被自動過濾

## 授權

MIT License
