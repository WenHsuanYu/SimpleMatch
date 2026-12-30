export default {
  parserPreset: {
    parserOpts: {
      headerPattern: /^(.*)$/,
      headerCorrespondence: ['subject'],
    },
  },
  rules: {
    // 1. 標題不可為空
    'subject-empty': [2, 'never'],
    // 2. 標題字數上限 50 字元 (level 2 = error)
    'header-max-length': [2, 'always', 50],
    // 3. 標題首字大寫 (sentence-case 允許首字母大寫，其餘視專有名詞而定)
    'subject-case': [2, 'always', ['sentence-case']],
    // 4. 標題結尾不加句號
    'subject-full-stop': [2, 'never', '.'],
    // 5. 標題與內文之間必須有空行分隔
    'body-leading-blank': [2, 'always'],
    // 6. 內文每行換行上限 72 字元
    'body-max-line-length': [2, 'always', 72],
  },
};
