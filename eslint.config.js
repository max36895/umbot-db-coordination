// eslint.config.js
const eslint = require('@eslint/js');
const tseslint = require('typescript-eslint');
const globals = require('globals');

module.exports = [
    {
        ignores: ['node_modules/**', 'dist/**', 'coverage/**'],
    },
    {
        files: ['**/*.ts'],
        languageOptions: {
            ecmaVersion: 2023,
            sourceType: 'module',
            parser: tseslint.parser,
            parserOptions: {
                ecmaVersion: 2025,
                sourceType: 'module',
                projectService: true,
                tsconfigRootDir: __dirname,
                allowDefaultProject: true,
            },
            globals: {
                ...globals.node,
                ...globals.es2023,
                ...globals.jest,
                NodeJS: 'readonly',
            },
        },
        plugins: {
            '@typescript-eslint': tseslint.plugin,
            security: require('eslint-plugin-security'),
        },
        rules: {
            ...eslint.configs.recommended.rules,
            ...tseslint.configs.recommended.rules,
            ...require('eslint-config-prettier').rules,

            'security/detect-object-injection': 'off',
            'security/detect-non-literal-fs-filename': 'off',
            'security/detect-unsafe-regex': 'error',

            '@typescript-eslint/explicit-function-return-type': 'warn',
            '@typescript-eslint/no-explicit-any': 'warn',
            '@typescript-eslint/ban-ts-comment': 'error',
            '@typescript-eslint/no-misused-promises': [
                'error',
                {
                    checksVoidReturn: {
                        attributes: false,
                        properties: false,
                        returns: false,
                        arguments: false,
                    },
                },
            ],
            '@typescript-eslint/no-floating-promises': 'error',
            '@typescript-eslint/await-thenable': 'error',

            'require-atomic-updates': 'error',
            curly: ['error', 'all'],
            'max-lines-per-function': ['warn', { max: 100 }],
            'no-prototype-builtins': 'warn',
            'no-constant-condition': 'warn',
            'no-unused-vars': 'off',
            'no-unused-private-class-members': 'error',
            'no-fallthrough': 'error',
            'no-eval': 'error',
            'no-implied-eval': 'error',
            'no-new-func': 'error',
            'no-constant-binary-expression': 'error',
            'prefer-const': 'error',
            'no-param-reassign': 'warn',
            '@typescript-eslint/no-unused-vars': [
                'error',
                { argsIgnorePattern: '^_', varsIgnorePattern: '^_' },
            ],
            'no-console': ['warn', { allow: ['warn', 'error', 'log'] }],
            complexity: ['warn', { max: 20, variant: 'classic' }],
            'max-depth': ['warn', { max: 4 }],
        },
    },
    {
        files: ['tests/**/*.ts'],
        rules: {
            '@typescript-eslint/no-unsafe-member-access': 'off',
            '@typescript-eslint/no-unsafe-assignment': 'off',
            '@typescript-eslint/no-unsafe-call': 'off',
            '@typescript-eslint/no-unsafe-argument': 'off',
            'require-atomic-updates': 'off',
            '@typescript-eslint/await-thenable': 'off',
            '@typescript-eslint/no-misused-promises': 'off',
            '@typescript-eslint/no-floating-promises': 'off',
            'max-lines-per-function': ['off'],
        },
    },
    {
        files: ['**/*.js'],
        languageOptions: {
            ecmaVersion: 2023,
            sourceType: 'commonjs',
            globals: {
                ...globals.node,
                ...globals.jest,
            },
        },
        plugins: {
            '@typescript-eslint': tseslint.plugin,
            security: require('eslint-plugin-security'),
        },
        rules: {
            ...eslint.configs.recommended.rules,
            'security/detect-unsafe-regex': 'error',
            'no-eval': 'error',
            'no-implied-eval': 'error',
            'no-new-func': 'error',
            '@typescript-eslint/await-thenable': 'off',
            '@typescript-eslint/no-misused-promises': 'off',
            '@typescript-eslint/no-floating-promises': 'off',
        },
    },
];
