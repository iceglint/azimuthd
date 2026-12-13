# 从平均值到最小二乘

同一份文档可以混合中文、行内公式和独立公式。例如，样本均值记为 $\bar{x}$，误差记为 $\varepsilon_i$；公式参与段落排版，不需要另做一张公式图片。

## 用一个目标表达问题

给定观测 $(x_i,y_i)$，用直线解释数据，最小化残差平方和：

$$
\hat{\beta}=\underset{\beta}{\operatorname{argmin}}\;\sum_{i=1}^{n}(y_i-x_i^{\mathsf T}\beta)^2
$$

当 $X^{\mathsf T}X$ 可逆时，解可以写成：

$$
\hat{\beta}=(X^{\mathsf T}X)^{-1}X^{\mathsf T}y
$$

## 矩阵与分段函数

$$
X=\begin{bmatrix}1&x_1\\1&x_2\\1&x_3\end{bmatrix},\qquad
w(t)=\begin{cases}t^2,&t\geq 0\\-t,&t<0\end{cases}
$$

矩阵、上标、下标、分式和分段函数由同一个数学引擎排版。正文仍保留正常的行距与段落层次。

| 符号 | 含义 |
| --- | --- |
| $n$ | 样本数量 |
| $\hat{\beta}$ | 参数估计值 |
| $\varepsilon_i$ | 第 i 个观测的误差 |

这是一份排版样稿。它验证的是表达与呈现能力，而不是替代具体问题的建模假设检查。
